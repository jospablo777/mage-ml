//! MySQL as the Python destination types and writes it (`destinations/mysql`): BIGINT
//! (UNSIGNED when the schema's minimum is not negative), DOUBLE, BOOLEAN, JSON, DATETIME(6),
//! LONGTEXT for text (VARCHAR(255) for key and unique columns), names cleaned and prefixed
//! with `_` when MySQL or SQL reserves them, and each value as the SQL expression
//! `build_insert_command` builds: `CAST('text' AS type)`, an integer, a number, or NULL.
//!
//! An array is written as Python writes it, `{a, b}` with each item as `str()` gives it.
//!
//! Different on purpose, where Python's SQL was broken: names are quoted with backticks (a
//! name MySQL reads as a number or keyword failed); text in a DOUBLE column that is not a
//! number is cast (Python wrote it into the statement as it was); NaN and infinite numbers
//! are NULL, which tap-postgres writes for them too: MySQL holds neither (Python's `nan` was
//! an unknown column, and one such value failed a sync, as tap-mongodb's NaN did).

use crate::names::{MYSQL_RESERVED, clean_column_name as clean_python};
use crate::pyvalue::float_str;
use crate::records::literal_eval;
use crate::schema::{Column, Dialect, FORMAT_DATETIME};
use crate::{PyValue, SingerError};

pub struct MySql;

/// A `singer.decimal` column: MySQL's widest exact number, 35 digits before the point and
/// 30 after.
const DECIMAL: &str = "DECIMAL(65,30)";

impl Dialect for MySql {
    fn string_type(&self) -> &str {
        "VARCHAR"
    }

    /// `convert_column_type`: the type values are cast to.
    fn convert(&self, singer_type: &str, settings: &PyValue) -> Option<String> {
        let datetime = settings.get("format").and_then(PyValue::as_str) == Some(FORMAT_DATETIME);
        Some(
            match singer_type {
                "boolean" | "integer" => "SIGNED",
                "number" => "DOUBLE",
                "decimal" => DECIMAL,
                "object" => "JSON",
                "string" if datetime => "DATETIME(6)",
                _ => "CHAR",
            }
            .to_string(),
        )
    }

    fn array_type(&self, _item_type_converted: &str) -> String {
        "LONGTEXT".into()
    }
}

/// A name in backticks, its own backticks doubled.
pub fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// `database`.`table`.
pub fn full_table_name(database: &str, table: &str) -> String {
    format!("{}.{}", quote(database), quote(table))
}

/// The MySQL destination's `clean_column_name`: lower case when asked, `\W` as `_`, and
/// `_` before a name MySQL or SQL reserves.
pub fn clean_column_name(name: &str, lower_case: bool) -> String {
    let cleaned = clean_python(name, lower_case, true);
    if MYSQL_RESERVED
        .binary_search(&cleaned.to_uppercase().as_str())
        .is_ok()
    {
        format!("_{cleaned}")
    } else {
        cleaned
    }
}

/// MySQL's limit on a table or column name, in characters.
pub const MAX_IDENTIFIER_CHARS: usize = 64;

/// What MySQL would refuse in a stream's names, said at once before any DDL: a table or
/// column name past [`MAX_IDENTIFIER_CHARS`] (error 1059 named only the first one) and
/// columns that become one after cleaning (names compare without case in MySQL). None when
/// the names are fine.
pub fn name_problems<'a>(
    table: &str,
    columns: impl IntoIterator<Item = &'a str>,
    lower_case: bool,
) -> Option<String> {
    let mut problems = Vec::new();
    if table.chars().count() > MAX_IDENTIFIER_CHARS {
        problems.push(format!(
            "the table name {table:?} has {} characters",
            table.chars().count()
        ));
    }
    let mut long = Vec::new();
    let mut seen: std::collections::HashMap<String, &str> = std::collections::HashMap::new();
    let mut clashes = Vec::new();
    for name in columns {
        let column = clean_column_name(name, lower_case);
        let length = column.chars().count();
        if length > MAX_IDENTIFIER_CHARS {
            long.push(format!("{column:?} ({length})"));
        }
        match seen.get(&column.to_lowercase()) {
            Some(first) => clashes.push(format!("{first:?} and {name:?} both become {column:?}")),
            None => {
                seen.insert(column.to_lowercase(), name);
            }
        }
    }
    if !long.is_empty() {
        problems.push(format!(
            "column names have more than {MAX_IDENTIFIER_CHARS} characters: {}",
            long.join(", ")
        ));
    }
    if !clashes.is_empty() {
        problems.push(format!(
            "columns become the same column (MySQL compares names without case): {}",
            clashes.join("; ")
        ));
    }
    if problems.is_empty() {
        return None;
    }
    Some(format!(
        "MySQL would refuse the stream's names: {}. Rename them before the destination, in a \
         transformer.",
        problems.join("; ")
    ))
}

fn not_negative(value: &PyValue) -> bool {
    match value {
        PyValue::Int(digits) | PyValue::Decimal(digits) => !digits.starts_with('-'),
        PyValue::Float(f) => *f >= 0.0,
        PyValue::Bool(_) => true,
        _ => false,
    }
}

/// `column_create_type`: the type of a new column.
pub fn create_type(column: &Column, is_key: bool) -> &'static str {
    match column.singer_type.as_str() {
        "boolean" => "BOOLEAN",
        "integer" => {
            if column.settings.get("minimum").is_some_and(not_negative) {
                "BIGINT UNSIGNED"
            } else {
                "BIGINT"
            }
        }
        "number" => "DOUBLE",
        "decimal" => DECIMAL,
        "object" => "JSON",
        _ if column.format() == Some(FORMAT_DATETIME) => "DATETIME(6)",
        _ if column.type_converted == "LONGTEXT" => "LONGTEXT",
        _ if is_key => "VARCHAR(255)",
        _ => "LONGTEXT",
    }
}

/// Whether the column's schema takes null: in its `type` or a type of its `anyOf`
/// (`is_nullable`), or, unlike Python, any value: no `type` at all, or an `anyOf` option
/// without one (tap-mongodb's `{}`), which takes null too.
fn nullable(column: &Column) -> bool {
    let has_null = |types: Option<&PyValue>| match types {
        Some(PyValue::List(types)) => types.iter().any(|t| t.as_str() == Some("null")),
        Some(PyValue::Str(text)) => text == "null",
        None => true,
        _ => false,
    };
    let any_of = column.settings.get("anyOf").and_then(PyValue::as_list);
    match column.settings.get("type") {
        Some(types) if has_null(Some(types)) => true,
        Some(_) => any_of.is_some_and(|options| options.iter().any(|o| has_null(o.get("type")))),
        None => any_of.is_none_or(|options| options.iter().any(|o| has_null(o.get("type")))),
    }
}

/// `build_create_table_command` for `database`.`table`.
pub fn create_table(
    database: &str,
    table: &str,
    columns: &[Column],
    unique_constraints: &[String],
    key_properties: &[String],
    lower_case: bool,
) -> String {
    let clean = |name: &str| clean_column_name(name, lower_case);
    let mut parts: Vec<String> = columns
        .iter()
        .map(|c| {
            let is_key = unique_constraints.contains(&c.name) || key_properties.contains(&c.name);
            let mut part = format!("{} {}", quote(&clean(&c.name)), create_type(c, is_key));
            if !nullable(c) {
                part.push_str(" NOT NULL");
            }
            part
        })
        .collect();
    if !unique_constraints.is_empty() {
        let cleaned: Vec<String> = unique_constraints.iter().map(|c| clean(c)).collect();
        let index_name = format!(
            "unique{}",
            std::iter::once(clean(&format!("{database}.{table}")))
                .chain(cleaned.iter().cloned())
                .collect::<Vec<_>>()
                .join("_")
        );
        // Python slices to 64 characters (code points), MySQL's limit for a name.
        let index_name: String = index_name.chars().take(64).collect();
        let quoted: Vec<String> = cleaned.iter().map(|c| quote(c)).collect();
        parts.push(format!(
            "CONSTRAINT {} Unique({})",
            quote(&index_name),
            quoted.join(", ")
        ));
    }
    if let Some(key) = key_properties.first() {
        parts.push(format!("PRIMARY KEY ({})", quote(&clean(key))));
    }
    format!(
        "CREATE TABLE {} ({})",
        full_table_name(database, table),
        parts.join(", ")
    )
}

/// `build_alter_table_command`: the columns a table lacks, added.
pub fn alter_table(
    database: &str,
    table: &str,
    new_columns: &[&Column],
    lower_case: bool,
) -> Option<String> {
    if new_columns.is_empty() {
        return None;
    }
    let parts: Vec<String> = new_columns
        .iter()
        .map(|c| {
            format!(
                "ADD COLUMN {} {}",
                quote(&clean_column_name(&c.name, lower_case)),
                create_type(c, false)
            )
        })
        .collect();
    Some(format!(
        "ALTER TABLE {} {}",
        full_table_name(database, table),
        parts.join(", ")
    ))
}

/// Appends `text` as a MySQL string literal: quotes doubled, and backslashes doubled
/// unless the session has `NO_BACKSLASH_ESCAPES`.
pub fn string_literal(text: &str, backslash_escapes: bool, out: &mut String) {
    out.push('\'');
    for c in text.chars() {
        match c {
            '\'' => out.push_str("''"),
            '\\' if backslash_escapes => out.push_str("\\\\"),
            c => out.push(c),
        }
    }
    out.push('\'');
}

/// Python's `int(text)` on a str: spaces around, a sign, digits with single underscores
/// between them; its digits without leading zeros. Python also reads digits of other
/// scripts, which go to MySQL's CAST here.
fn python_int(text: &str) -> Option<String> {
    // str.isspace(): Unicode spaces and the separators U+001C to U+001F.
    let text = text.trim_matches(|c: char| c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c));
    let (negative, digits) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    if digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__")
        || !digits.bytes().all(|b| b.is_ascii_digit() || b == b'_')
    {
        return None;
    }
    let plain: String = digits.chars().filter(|c| *c != '_').collect();
    let trimmed = plain.trim_start_matches('0');
    Some(match (trimmed.is_empty(), negative) {
        (true, _) => "0".into(),
        (false, true) => format!("-{trimmed}"),
        (false, false) => trimmed.to_string(),
    })
}

/// Text MySQL reads as a number literal: `[+-]digits[.digits][e[+-]digits]`.
fn number_literal(text: &str) -> bool {
    let body = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(i) => (&body[..i], Some(&body[i + 1..])),
        None => (body, None),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    let mantissa_ok =
        (!whole.is_empty() || !fraction.is_empty()) && digits(whole) && digits(fraction);
    let exponent_ok = exponent.is_none_or(|e| {
        let e = e.strip_prefix(['+', '-']).unwrap_or(e);
        !e.is_empty() && digits(e)
    });
    mantissa_ok && exponent_ok
}

fn refuse(column: &Column, why: String) -> SingerError {
    SingerError::Invalid(format!("Column {}: {why}", column.name))
}

/// Appends the SQL expression of a column's value, as `build_insert_command` builds it
/// for MySQL (see the module's notes for where it differs on purpose).
pub fn write_value(
    column: &Column,
    value: Option<&PyValue>,
    backslash_escapes: bool,
    out: &mut String,
) -> Result<(), SingerError> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        out.push_str("NULL");
        return Ok(());
    };
    if column.is_array() {
        let evaluated;
        let value = match value {
            PyValue::Str(s) => {
                evaluated = literal_eval(s)
                    .map_err(|e| refuse(column, format!("{s:?} is not a Python literal ({e}).")))?;
                &evaluated
            }
            other => other,
        };
        // As Python: `{a, b}`, each item as str() writes it (Python lost its backslashes).
        let items: Vec<String> = match value {
            PyValue::List(items) => items.iter().map(PyValue::py_str_any).collect(),
            PyValue::Str(s) => s.chars().map(String::from).collect(),
            PyValue::Dict(pairs) => pairs.iter().map(|(k, _)| k.clone()).collect(),
            other => {
                return Err(refuse(
                    column,
                    format!("an array column; {} is not one.", other.dumps()),
                ));
            }
        };
        string_literal(&format!("{{{}}}", items.join(", ")), backslash_escapes, out);
        return Ok(());
    }
    let json =
        matches!(value, PyValue::Dict(_) | PyValue::List(_)) || column.singer_type == "object";
    let text = if json {
        value.dumps()
    } else {
        value.py_str().expect("a scalar")
    };
    let kind = column.type_converted.as_str();
    if kind.contains("DOUBLE") {
        match value {
            PyValue::Float(f) if !f.is_finite() => out.push_str("NULL"),
            PyValue::Int(_) | PyValue::Float(_) | PyValue::Decimal(_) | PyValue::Bool(_) => {
                out.push_str(&text);
            }
            PyValue::Str(s) if number_literal(s) => out.push_str(s),
            _ => {
                out.push_str("CAST(");
                string_literal(&text, backslash_escapes, out);
                out.push_str(" AS DOUBLE)");
            }
        }
        return Ok(());
    }
    if kind == "SIGNED" {
        // Python tests the escaped text, which has no quote or backslash that parses.
        let int = match text.as_str() {
            "True" => Some("1".to_string()),
            "False" => Some("0".to_string()),
            _ => python_int(&text),
        };
        if let Some(int) = int {
            out.push_str(&int);
            return Ok(());
        }
    }
    // MySQL reads an offset (+00:00) in a date-time but not the Z sources write for UTC.
    let utc;
    let text = match text.strip_suffix(['Z', 'z']) {
        Some(rest)
            if kind.starts_with("DATETIME") && rest.ends_with(|c: char| c.is_ascii_digit()) =>
        {
            utc = format!("{rest}+00:00");
            &utc
        }
        _ => &text,
    };
    out.push_str("CAST(");
    string_literal(text, backslash_escapes, out);
    out.push_str(" AS ");
    out.push_str(kind);
    out.push(')');
    Ok(())
}

/// How LOAD DATA assigns a column from its user variable `var`, so MySQL converts the text
/// [`load_text`] gives as the INSERT expression would: the same CAST for JSON and date-times,
/// the text itself for numbers and text.
pub fn load_assignment(column: &Column, var: &str) -> String {
    let kind = column.type_converted.as_str();
    if column.is_array() || kind == "SIGNED" || kind.contains("DOUBLE") || kind == "CHAR" {
        var.to_string()
    } else {
        format!("CAST({var} AS {kind})")
    }
}

/// A value's text for LOAD DATA (None: NULL), or `Ok(Err(()))` when only the INSERT
/// expression gives Python's value: text in a numeric column that is not a number, a list
/// or dict there. Refuses what [`write_value`] refuses.
#[allow(clippy::result_unit_err)]
pub fn load_text(
    column: &Column,
    value: Option<&PyValue>,
) -> Result<Result<Option<String>, ()>, SingerError> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(Ok(None));
    };
    let kind = column.type_converted.as_str();
    if column.is_array() {
        // The literal is the text, quoted; its quotes and backslashes are the SQL's.
        let mut literal = String::new();
        write_value(column, Some(value), false, &mut literal)?;
        let text = &literal[1..literal.len() - 1];
        return Ok(Ok(Some(text.replace("''", "'"))));
    }
    let json =
        matches!(value, PyValue::Dict(_) | PyValue::List(_)) || column.singer_type == "object";
    if kind.contains("DOUBLE") {
        return Ok(match value {
            PyValue::Float(f) if !f.is_finite() => Ok(None),
            PyValue::Float(f) => Ok(Some(float_str(*f))),
            PyValue::Int(digits) | PyValue::Decimal(digits) => Ok(Some(digits.clone())),
            PyValue::Bool(b) => Ok(Some(if *b { "1" } else { "0" }.into())),
            PyValue::Str(s) if !json && number_literal(s) => Ok(Some(s.clone())),
            _ => Err(()),
        });
    }
    let text = if json {
        value.dumps()
    } else {
        value.py_str().expect("a scalar")
    };
    if kind == "SIGNED" {
        return Ok(match text.as_str() {
            "True" => Ok(Some("1".into())),
            "False" => Ok(Some("0".into())),
            _ => python_int(&text).map(Some).ok_or(()),
        });
    }
    if kind.starts_with("DATETIME")
        && let Some(rest) = text.strip_suffix(['Z', 'z'])
        && rest.ends_with(|c: char| c.is_ascii_digit())
    {
        return Ok(Ok(Some(format!("{rest}+00:00"))));
    }
    Ok(Ok(Some(text)))
}

/// Appends a LOAD DATA field: `\N` for NULL; backslash, tab, newline, carriage return and
/// NUL escaped with a backslash.
pub fn load_field(text: Option<&str>, out: &mut Vec<u8>) {
    let Some(text) = text else {
        out.extend_from_slice(b"\\N");
        return;
    };
    for b in text.bytes() {
        match b {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            0 => out.extend_from_slice(b"\\0"),
            b => out.push(b),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn names_mysql_would_refuse_are_named_at_once() {
        let long = "c".repeat(70);
        let problem = name_problems("items", [long.as_str(), "Total", "total", "ok"], false)
            .expect("problems");
        assert!(problem.contains(&format!("{long:?} (70)")), "{problem}");
        assert!(
            problem.contains("\"Total\" and \"total\" both become \"total\""),
            "{problem}"
        );
        assert!(
            name_problems(&"t".repeat(65), ["a"], false)
                .unwrap()
                .contains("has 65 characters")
        );
        // 64 characters, with letters of two bytes: fine.
        assert_eq!(
            name_problems("items", ["ñ".repeat(64).as_str(), "id"], false),
            None
        );
    }

    use super::*;
    use crate::records::prepare;
    use crate::schema::columns;

    fn fixture(name: &str) -> serde_json::Value {
        let path = format!("{}/tests/golden/{name}.json", env!("CARGO_MANIFEST_DIR"));
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
    }

    /// A schema of the fixture, its properties in their order (serde_json sorts them).
    fn schema_of(name: &str) -> PyValue {
        let path = format!(
            "{}/tests/golden/mysql_schemas.json",
            env!("CARGO_MANIFEST_DIR")
        );
        PyValue::parse(&std::fs::read_to_string(path).unwrap())
            .unwrap()
            .get(name)
            .cloned()
            .unwrap()
    }

    #[test]
    fn names_match_the_python_destination() {
        for case in fixture("mysql_names").as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let lower = case["lower"].as_bool().unwrap();
            assert_eq!(
                clean_column_name(name, lower),
                case["clean"].as_str().unwrap(),
                "{name:?} lower={lower}"
            );
        }
    }

    /// Python's DDL with our backticks removed: the same statement.
    #[test]
    fn ddl_matches_the_python_destination() {
        let strings = |v: &serde_json::Value| -> Vec<String> {
            v.as_array()
                .unwrap()
                .iter()
                .map(|s| s.as_str().unwrap().to_string())
                .collect()
        };
        let cases = fixture("mysql_ddl");
        for case in cases.as_array().unwrap() {
            let name = case["schema"].as_str().unwrap();
            let lower = case["lower"].as_bool().unwrap();
            let columns = columns(&schema_of(name), &MySql).unwrap();
            let create = create_table(
                "db",
                "Tbl",
                &columns,
                &strings(&case["unique"]),
                &strings(&case["keys"]),
                lower,
            );
            assert_eq!(
                create.replace('`', ""),
                case["create"].as_str().unwrap(),
                "{name} {case}"
            );
            let all: Vec<&Column> = columns.iter().collect();
            let alter = alter_table("db", "Tbl", &all, lower).unwrap();
            assert_eq!(
                alter.replace('`', ""),
                case["alter"].as_str().unwrap(),
                "{name}"
            );
        }
        assert!(cases.as_array().unwrap().len() >= 40);
    }

    /// Where Python's SQL was broken and ours differs on purpose.
    fn differs_on_purpose(column: &Column, python: &str, value: Option<&PyValue>) -> bool {
        let broken_double = column.type_converted.contains("DOUBLE")
            && !(number_literal(python)
                || python == "True"
                || python == "False"
                || python == "NULL");
        let not_finite = matches!(value, Some(PyValue::Float(f)) if !f.is_finite());
        broken_double || not_finite
    }

    #[test]
    fn a_column_that_takes_any_value_takes_null() {
        let schema = PyValue::parse(
            r#"{"properties": {"score": {"anyOf": [{"type": "number"}, {}]}, "doc": {}, "n": {"type": ["integer"]}, "k": {"anyOf": [{"type": "integer"}]}}}"#,
        )
        .unwrap();
        let found: Vec<(String, bool)> = columns(&schema, &MySql)
            .unwrap()
            .iter()
            .map(|c| (c.name.clone(), nullable(c)))
            .collect();
        assert_eq!(
            found,
            [
                ("score".to_string(), true),
                ("doc".to_string(), true),
                ("n".to_string(), false),
                ("k".to_string(), false),
            ]
        );
    }

    #[test]
    fn a_singer_decimal_is_written_exactly() {
        let schema = PyValue::parse(
            r#"{"properties": {"v": {"type": ["null", "string"], "format": "singer.decimal"}}}"#,
        )
        .unwrap();
        let column = &columns(&schema, &MySql).unwrap()[0];
        assert_eq!(create_type(column, false), "DECIMAL(65,30)");
        let mut insert = String::new();
        let value = PyValue::Str("12345678901234567890.123456789012345678".into());
        write_value(column, Some(&value), true, &mut insert).unwrap();
        assert_eq!(
            insert,
            "CAST('12345678901234567890.123456789012345678' AS DECIMAL(65,30))"
        );
        assert_eq!(load_assignment(column, "@v"), "CAST(@v AS DECIMAL(65,30))");
    }

    #[test]
    fn nan_and_infinities_are_null() {
        let schema =
            PyValue::parse(r#"{"properties": {"v": {"type": ["null", "number"]}}}"#).unwrap();
        let column = &columns(&schema, &MySql).unwrap()[0];
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut insert = String::new();
            write_value(column, Some(&PyValue::Float(value)), true, &mut insert).unwrap();
            assert_eq!(insert, "NULL");
            assert_eq!(
                load_text(column, Some(&PyValue::Float(value))).unwrap(),
                Ok(None)
            );
        }
    }

    #[test]
    fn cells_match_the_python_destination() {
        let types = [
            ("integer", r#"{"type": ["null", "integer"]}"#),
            ("boolean", r#"{"type": ["null", "boolean"]}"#),
            ("number", r#"{"type": ["null", "number"]}"#),
            ("object", r#"{"type": ["null", "object"]}"#),
            (
                "datetime",
                r#"{"type": ["null", "string"], "format": "date-time"}"#,
            ),
            ("string", r#"{"type": ["null", "string"]}"#),
        ];
        let (mut same, mut different) = (0, 0);
        for case in fixture("mysql_cells").as_array().unwrap() {
            let raw = case["json"].as_str().unwrap();
            let (stream_schema, column_name, record) = match case["type"].as_str() {
                Some(kind) => {
                    let property = types.iter().find(|(k, _)| *k == kind).unwrap().1;
                    let schema =
                        PyValue::parse(&format!(r#"{{"properties": {{"v": {property}}}}}"#))
                            .unwrap();
                    let record = PyValue::parse(&format!(r#"{{"v": {raw}}}"#)).unwrap();
                    (schema, "v".to_string(), record)
                }
                None => {
                    let schema = schema_of(case["schema"].as_str().unwrap());
                    let record = prepare(&PyValue::parse(raw).unwrap(), &schema, false).unwrap();
                    (schema, case["column"].as_str().unwrap().to_string(), record)
                }
            };
            let columns = columns(&stream_schema, &MySql).unwrap();
            let column = columns.iter().find(|c| c.name == column_name).unwrap();
            let value = record.get(&column_name);
            let mut ours = String::new();
            let result = write_value(column, value, true, &mut ours);
            let Some(python) = case["sql"].as_str() else {
                assert!(
                    result.is_err() || column.is_array(),
                    "{raw} {column_name}: {ours}"
                );
                continue;
            };
            if differs_on_purpose(column, python, value) {
                different += 1;
                continue;
            }
            result.unwrap_or_else(|e| panic!("{raw} {column_name}: {e}"));
            assert_eq!(
                ours, python,
                "{raw} into {column_name} ({})",
                column.type_converted
            );
            same += 1;
        }
        assert!(
            same > 350 && different < 60,
            "{same} same, {different} different"
        );
    }

    /// LOAD DATA's text of every fixture cell is what the INSERT expression holds: the CAST's
    /// text, the number, or NULL; values only CAST gets right go to INSERT.
    #[test]
    fn load_text_matches_the_insert_expression() {
        let (mut loaded, mut inserted) = (0, 0);
        for case in fixture("mysql_cells").as_array().unwrap() {
            let Some(kind) = case["type"].as_str() else {
                continue;
            };
            let property = match kind {
                "integer" => r#"{"type": ["null", "integer"]}"#,
                "boolean" => r#"{"type": ["null", "boolean"]}"#,
                "number" => r#"{"type": ["null", "number"]}"#,
                "object" => r#"{"type": ["null", "object"]}"#,
                "datetime" => r#"{"type": ["null", "string"], "format": "date-time"}"#,
                _ => r#"{"type": ["null", "string"]}"#,
            };
            let schema =
                PyValue::parse(&format!(r#"{{"properties": {{"v": {property}}}}}"#)).unwrap();
            let column = &columns(&schema, &MySql).unwrap()[0];
            let raw = case["json"].as_str().unwrap();
            let record = PyValue::parse(&format!(r#"{{"v": {raw}}}"#)).unwrap();
            let mut insert = String::new();
            let Ok(()) = write_value(column, record.get("v"), false, &mut insert) else {
                assert!(load_text(column, record.get("v")).is_err(), "{raw}");
                continue;
            };
            match load_text(column, record.get("v")).unwrap() {
                Err(()) => {
                    assert!(insert.starts_with("CAST("), "{raw} {kind}: {insert}");
                    inserted += 1;
                }
                Ok(None) => assert_eq!(insert, "NULL"),
                Ok(Some(text)) => {
                    let expected = match insert.strip_prefix("CAST('") {
                        Some(rest) => rest[..rest.rfind("' AS ").unwrap()].replace("''", "'"),
                        None => match insert.as_str() {
                            "True" => "1".into(),
                            "False" => "0".into(),
                            other => other.to_string(),
                        },
                    };
                    assert_eq!(text, expected, "{raw} {kind}");
                    loaded += 1;
                }
            }
        }
        assert!(
            loaded > 200 && inserted > 50,
            "{loaded} loaded, {inserted} inserted"
        );
        let mut out = Vec::new();
        load_field(Some("a\tb\\c\n\0"), &mut out);
        out.push(b'\t');
        load_field(None, &mut out);
        assert_eq!(out, b"a\\tb\\\\c\\n\\0\t\\N");
    }

    #[test]
    fn odd_values() {
        assert_eq!(python_int(" -0_1 ").as_deref(), Some("-1"));
        assert_eq!(python_int("-0").as_deref(), Some("0"));
        assert_eq!(python_int("1__0"), None);
        assert_eq!(python_int("_1"), None);
        assert_eq!(python_int("1.0"), None);
        assert!(number_literal("1e+16") && number_literal(".5") && number_literal("-0.0"));
        assert!(!number_literal("nan") && !number_literal("1e") && !number_literal("."));
        let column = &columns(
            &PyValue::parse(r#"{"properties": {"at": {"type": "string", "format": "date-time"}}}"#)
                .unwrap(),
            &MySql,
        )
        .unwrap()[0];
        let mut out = String::new();
        write_value(
            column,
            Some(&PyValue::Str("2026-01-02T03:04:05Z".into())),
            true,
            &mut out,
        )
        .unwrap();
        assert_eq!(out, "CAST('2026-01-02T03:04:05+00:00' AS DATETIME(6))");
        let mut out = String::new();
        string_literal("it's \\", false, &mut out);
        assert_eq!(out, r"'it''s \'");
    }
}
