//! PostgreSQL as the Python destination types and writes it
//! (`destinations/postgresql`): JSONB for objects, TIMESTAMPTZ for date-time strings, TEXT
//! for the rest of the strings, `type[]` arrays, double-quoted names with their quotes
//! removed, and array values as PostgreSQL array text.

use crate::PyValue;
use crate::names::clean_column_name;
use crate::schema::{Column, Dialect, FORMAT_DATETIME, FORMAT_EXACT_NUMBER};

pub struct Postgres;

impl Dialect for Postgres {
    fn string_type(&self) -> &'static str {
        "TEXT"
    }

    fn convert(&self, singer_type: &str, settings: &PyValue) -> Option<String> {
        let format = settings.get("format").and_then(PyValue::as_str);
        let datetime = format == Some(FORMAT_DATETIME);
        Some(
            match singer_type {
                "object" => "JSONB",
                "string" if datetime => "TIMESTAMPTZ",
                "boolean" => "BOOLEAN",
                "integer" => return Some(whole_number_type(settings)),
                // A source's numeric column: every digit, as the source has it.
                "number" if format == Some(FORMAT_EXACT_NUMBER) => "NUMERIC",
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

/// An integer column's type: BIGINT, or NUMERIC with as many digits as its widest bound when
/// a bound (`minimum`, `maximum`) passes BIGINT's, as a MySQL `bigint unsigned` does. Made
/// BIGINT, such a column failed on 18446744073709551615.
fn whole_number_type(settings: &PyValue) -> String {
    let digits = ["minimum", "maximum"]
        .into_iter()
        .filter_map(|key| match settings.get(key) {
            Some(PyValue::Int(text)) => Some(text.as_str()),
            _ => None,
        })
        .filter(|text| text.parse::<i64>().is_err())
        .map(|text| text.trim_start_matches('-').len())
        .max();
    match digits {
        Some(digits) => format!("NUMERIC({digits},0)"),
        None => "BIGINT".to_string(),
    }
}

/// A name in double quotes, its own double quotes removed (`_wrap_with_quotes`).
pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', ""))
}

pub fn full_table_name(schema: &str, table: &str) -> String {
    format!("{}.{}", quote(schema), quote(table))
}

/// The longest name PostgreSQL keeps (NAMEDATALEN - 1 bytes); it cuts a longer one at a
/// character boundary.
pub const MAX_IDENTIFIER_BYTES: usize = 63;

/// A name as PostgreSQL stores it: cut to [`MAX_IDENTIFIER_BYTES`] at a character boundary.
pub fn stored_identifier(name: &str) -> &str {
    if name.len() <= MAX_IDENTIFIER_BYTES {
        return name;
    }
    let mut end = MAX_IDENTIFIER_BYTES;
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    &name[..end]
}

/// How a destination names its columns.
#[derive(Debug, Clone, Copy)]
pub struct Naming {
    pub lower_case: bool,
    pub allow_reserved_words: bool,
}

impl Naming {
    /// A column's name as the table has it: cleaned as Python cleaned it, then cut as
    /// PostgreSQL cuts it. Compared uncut with the table's own names, a column longer than
    /// 63 bytes looked missing on every sync after the first, which then failed adding it.
    pub fn clean(&self, name: &str) -> String {
        stored_identifier(&clean_column_name(
            name,
            self.lower_case,
            self.allow_reserved_words,
        ))
        .to_string()
    }

    /// Source columns that become the same column of the table (cleaning, cutting), as a
    /// message that names them; PostgreSQL refused the table with "specified more than once".
    pub fn duplicate_columns<'a>(
        &self,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Option<String> {
        let mut seen: std::collections::HashMap<String, &str> = std::collections::HashMap::new();
        let mut clashes = Vec::new();
        for name in names {
            let column = self.clean(name);
            match seen.get(&column) {
                Some(first) => {
                    clashes.push(format!("{first:?} and {name:?} both become {column:?}"));
                }
                None => {
                    seen.insert(column, name);
                }
            }
        }
        if clashes.is_empty() {
            return None;
        }
        Some(format!(
            "Columns of the stream become the same column of the table: {}. PostgreSQL keeps \
             the first 63 bytes of a name, and names are cleaned (lower case, characters other \
             than letters, digits and _ replaced). Rename one of each pair before the \
             destination, in a transformer.",
            clashes.join("; ")
        ))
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

    /// A number with the exact-number format is NUMERIC; other numbers double precision.
    #[test]
    fn exact_numbers_are_numeric_columns() {
        let exact = PyValue::parse(r#"{"type": ["null", "number"], "format": "decimal"}"#).unwrap();
        let plain = PyValue::parse(r#"{"type": ["null", "number"]}"#).unwrap();
        assert_eq!(
            Postgres.convert("number", &exact).as_deref(),
            Some("NUMERIC")
        );
        assert_eq!(
            Postgres.convert("number", &plain).as_deref(),
            Some("DOUBLE PRECISION")
        );
    }

    /// An integer is BIGINT unless a bound passes BIGINT's: a `bigint unsigned`'s maximum
    /// makes NUMERIC(20,0), which holds 18446744073709551615.
    #[test]
    fn integers_past_bigint_are_numeric_columns() {
        let converted =
            |schema: &str| Postgres.convert("integer", &PyValue::parse(schema).unwrap());
        assert_eq!(
            converted(r#"{"type": "integer", "minimum": 0, "maximum": 18446744073709551615}"#)
                .as_deref(),
            Some("NUMERIC(20,0)")
        );
        assert_eq!(
            converted(r#"{"type": "integer", "minimum": -100000000000000000000}"#).as_deref(),
            Some("NUMERIC(21,0)")
        );
        for fits in [
            r#"{"type": "integer"}"#,
            r#"{"type": "integer", "minimum": 0}"#,
            r#"{"type": "integer", "maximum": 9223372036854775807}"#,
        ] {
            assert_eq!(converted(fits).as_deref(), Some("BIGINT"), "{fits}");
        }
    }

    use crate::schema::columns;
    use crate::schema::tests::schema;

    const NAMING: Naming = Naming {
        lower_case: true,
        allow_reserved_words: false,
    };

    #[test]
    fn names_are_cut_as_postgresql_cuts_them() {
        let long = "a_very_long_column_name_that_goes_on_and_on_for_more_than_sixty_three_bytes";
        assert_eq!(NAMING.clean(long), &long[..63]);
        assert_eq!(NAMING.clean("short"), "short");
        // 'é' is two bytes; the cut does not split it.
        let accents = "é".repeat(40);
        assert_eq!(NAMING.clean(&accents), "é".repeat(31));
        assert_eq!(stored_identifier(&accents).len(), 62);
    }

    #[test]
    fn columns_that_become_one_are_named() {
        let base = "a_very_long_column_name_that_goes_on_and_on_for_more_than_sixty_three";
        let one = format!("{base}_one");
        let two = format!("{base}_two");
        let message = NAMING
            .duplicate_columns([one.as_str(), two.as_str(), "id"])
            .unwrap();
        assert!(
            message.contains(&format!("{one:?} and {two:?} both become")),
            "{message}"
        );
        let message = NAMING
            .duplicate_columns(["Name", "name", "a-b", "a_b"])
            .unwrap();
        assert!(
            message.contains("\"Name\" and \"name\" both become \"name\""),
            "{message}"
        );
        assert!(
            message.contains("\"a-b\" and \"a_b\" both become \"a_b\""),
            "{message}"
        );
        assert!(NAMING.duplicate_columns(["id", "name"]).is_none());
    }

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
