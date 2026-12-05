//! PostgreSQL as the Python destination types and writes it
//! (`destinations/postgresql`): JSONB for objects, TIMESTAMPTZ for date-time strings, TEXT
//! for the rest of the strings, `type[]` arrays, double-quoted names with their quotes
//! removed, and array values as PostgreSQL array text.

use crate::PyValue;
use crate::names::clean_column_name;
use crate::schema::{Column, Dialect, FORMAT_DATETIME};

pub struct Postgres;

impl Dialect for Postgres {
    fn string_type(&self) -> &str {
        "TEXT"
    }

    fn convert(&self, singer_type: &str, settings: &PyValue) -> Option<String> {
        let datetime = settings.get("format").and_then(PyValue::as_str) == Some(FORMAT_DATETIME);
        Some(
            match singer_type {
                "object" => "JSONB",
                "string" if datetime => "TIMESTAMPTZ",
                "boolean" => "BOOLEAN",
                "integer" => "BIGINT",
                "number" => "DOUBLE PRECISION",
                "decimal" => "NUMERIC",
                "string" => "TEXT",
                _ => return None,
            }
            .to_string(),
        )
    }

    fn array_type(&self, item_type_converted: &str) -> String {
        format!("{item_type_converted}[]")
    }
}

/// A name in double quotes, its own double quotes removed (`_wrap_with_quotes`).
pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', ""))
}

pub fn full_table_name(schema: &str, table: &str) -> String {
    format!("{}.{}", quote(schema), quote(table))
}

/// How a destination names its columns.
#[derive(Debug, Clone, Copy)]
pub struct Naming {
    pub lower_case: bool,
    pub allow_reserved_words: bool,
}

impl Naming {
    pub fn clean(&self, name: &str) -> String {
        clean_column_name(name, self.lower_case, self.allow_reserved_words)
    }

    /// A column as a quoted identifier: cleaned, then quoted as Python writes it
    /// (`"name"`, with no quotes removed).
    pub fn column(&self, name: &str) -> String {
        format!("\"{}\"", self.clean(name))
    }
}

/// `build_create_table_command` with PostgreSQL's quotes and IF NOT EXISTS.
pub fn create_table(
    full_table_name: &str,
    columns: &[Column],
    unique_constraints: &[String],
    key_properties: &[String],
    naming: Naming,
) -> String {
    let mut parts: Vec<String> = columns
        .iter()
        .map(|c| format!("{} {}", naming.column(&c.name), c.type_converted))
        .collect();
    if !unique_constraints.is_empty() {
        let cleaned: Vec<String> = unique_constraints.iter().map(|c| naming.clean(c)).collect();
        let mut index_name = format!(
            "unique{}",
            std::iter::once(naming.clean(full_table_name))
                .chain(cleaned.iter().cloned())
                .collect::<Vec<_>>()
                .join("_")
        );
        // Python slices to 64 characters (code points), not bytes.
        if index_name.chars().count() > 64 {
            index_name = index_name.chars().take(64).collect();
        }
        let quoted: Vec<String> = cleaned.iter().map(|c| format!("\"{c}\"")).collect();
        parts.push(format!(
            "CONSTRAINT {index_name} UNIQUE ({})",
            quoted.join(", ")
        ));
    }
    if !key_properties.is_empty() {
        let keys: Vec<String> = key_properties.iter().map(|k| naming.column(k)).collect();
        parts.push(format!("PRIMARY KEY ({})", keys.join(", ")));
    }
    format!(
        "CREATE TABLE IF NOT EXISTS {full_table_name} ({})",
        parts.join(", ")
    )
}

/// `build_alter_table_command`: the columns a table lacks, added.
pub fn alter_table(
    full_table_name: &str,
    new_columns: &[&Column],
    naming: Naming,
) -> Option<String> {
    if new_columns.is_empty() {
        return None;
    }
    let parts: Vec<String> = new_columns
        .iter()
        .map(|c| format!("ADD COLUMN {} {}", naming.column(&c.name), c.type_converted))
        .collect();
    Some(format!(
        "ALTER TABLE {full_table_name} {}",
        parts.join(", ")
    ))
}

/// `array_literal`: a PostgreSQL array's text. Elements are quoted and escaped, None is
/// NULL, nested lists are nested arrays, booleans `true`/`false`, numbers as Python prints
/// them, objects as their JSON.
pub fn array_literal(values: &[PyValue]) -> String {
    let mut out = String::from("{");
    for (i, value) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match value {
            PyValue::Null => out.push_str("NULL"),
            PyValue::List(items) => out.push_str(&array_literal(items)),
            PyValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            PyValue::Int(_) | PyValue::Float(_) => out.push_str(&value.py_str().expect("a scalar")),
            PyValue::Dict(_) => quote_element(&value.dumps(), &mut out),
            PyValue::Str(s) | PyValue::Decimal(s) => quote_element(s, &mut out),
        }
    }
    out.push('}');
    out
}

fn quote_element(text: &str, out: &mut String) {
    out.push('"');
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            _ => out.push(c),
        }
    }
    out.push('"');
}

/// A JSONB[] value (`convert_array` with JSONB items): each element as JSON text (a
/// string element is taken as JSON text already), None as NULL.
pub fn jsonb_array_literal(values: &[PyValue]) -> String {
    let mut out = String::from("{");
    for (i, value) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match value {
            PyValue::Null => out.push_str("NULL"),
            PyValue::Str(s) => quote_element(s, &mut out),
            other => quote_element(&other.dumps(), &mut out),
        }
    }
    out.push('}');
    out
}

/// The text PostgreSQL reads for an array column's value.
pub fn array_text(column: &Column, values: &[PyValue]) -> String {
    let jsonb = column
        .item_type_converted
        .as_deref()
        .is_some_and(|t| t.eq_ignore_ascii_case("JSONB"));
    if jsonb {
        jsonb_array_literal(values)
    } else {
        array_literal(values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::columns;
    use crate::schema::tests::schema;

    #[test]
    fn create_table_matches_python() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/postgres_ddl.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let columns = columns(&schema(case["schema"].as_str().unwrap()), &Postgres).unwrap();
            let strings = |key: &str| -> Vec<String> {
                case[key]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_string())
                    .collect()
            };
            let naming = Naming {
                lower_case: case["lower"].as_bool().unwrap(),
                allow_reserved_words: false,
            };
            let ddl = create_table(
                &full_table_name("My Schema", "Tbl"),
                &columns,
                &strings("unique"),
                &strings("keys"),
                naming,
            );
            assert_eq!(ddl, case["ddl"].as_str().unwrap(), "{case}");
        }
    }

    #[test]
    fn array_text_matches_python() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/postgres_arrays.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let raw = case["json"].as_str().unwrap();
            let PyValue::List(values) = PyValue::parse(raw).unwrap() else {
                panic!("{raw}")
            };
            assert_eq!(
                array_literal(&values),
                case["literal"].as_str().unwrap(),
                "{raw}"
            );
            if case["item_type_converted"] == "JSONB" {
                // Python: ARRAY['e1', NULL]::JSONB[]; the same elements, as array text.
                let expression = case["expression"].as_str().unwrap();
                let inner = expression
                    .strip_prefix("ARRAY[")
                    .and_then(|e| e.strip_suffix("]::JSONB[]"))
                    .unwrap();
                let python: Vec<Option<String>> = split_sql_list(inner);
                let ours = parse_array_text(&jsonb_array_literal(&values));
                assert_eq!(ours, python, "{raw}");
            }
        }
    }

    /// `'a', NULL, 'it''s'` as SQL literals.
    fn split_sql_list(text: &str) -> Vec<Option<String>> {
        let mut out = Vec::new();
        let mut chars = text.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\'' => {
                    let mut s = String::new();
                    loop {
                        match chars.next() {
                            Some('\'') if chars.peek() == Some(&'\'') => {
                                chars.next();
                                s.push('\'');
                            }
                            Some('\'') => break,
                            Some(c) => s.push(c),
                            None => panic!("unterminated"),
                        }
                    }
                    out.push(Some(s));
                }
                'N' => {
                    for _ in 0..3 {
                        chars.next();
                    }
                    out.push(None);
                }
                _ => {}
            }
        }
        out
    }

    /// A one-level array text's elements.
    fn parse_array_text(text: &str) -> Vec<Option<String>> {
        let inner = &text[1..text.len() - 1];
        let mut out = Vec::new();
        let mut chars = inner.chars().peekable();
        while chars.peek().is_some() {
            if chars.peek() == Some(&'"') {
                chars.next();
                let mut s = String::new();
                loop {
                    match chars.next() {
                        Some('\\') => s.push(chars.next().unwrap()),
                        Some('"') => break,
                        Some(c) => s.push(c),
                        None => panic!("unterminated"),
                    }
                }
                out.push(Some(s));
            } else {
                let word: String = chars.by_ref().take_while(|c| *c != ',').collect();
                out.push(if word == "NULL" { None } else { Some(word) });
                continue;
            }
            if chars.peek() == Some(&',') {
                chars.next();
            }
        }
        out
    }

    #[test]
    fn names_are_quoted_as_python_quotes_them() {
        assert_eq!(full_table_name("a\"b", "T"), "\"ab\".\"T\"");
        let naming = Naming {
            lower_case: true,
            allow_reserved_words: false,
        };
        assert_eq!(naming.column("Select"), "\"_select\"");
        assert_eq!(naming.column("Customer Name"), "\"customer_name\"");
    }
}
