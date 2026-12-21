//! A stream schema's columns as the Python SQL destinations type them
//! (`destinations/sql/utils.py` `column_type_mapping`), with a dialect's conversion of
//! Singer types to column types. Python's quirks are kept on purpose: the first non-null
//! type wins, `anyOf` lends its `format` and item types, a string `items.items.type` adds
//! its letters as item types, and an unknown type becomes the string type.
//!
//! Unlike Python, a column whose schema allows any value (`{}`, or an `anyOf` with a `{}`
//! option and no typed one), as tap-mongodb writes, is an `object` column (JSON); Python
//! failed with an `IndexError` (`SINGER_GAPS` F1).
//!
//! Schemas are read as [`PyValue`]s, whose dicts keep their order as Python's do: the
//! columns of a table come in the schema's order.

use crate::{PyValue, SingerError};

pub const FORMAT_DATETIME: &str = "date-time";
/// singer-python's and singer-sdk's exact numbers, written as strings.
pub const FORMAT_DECIMAL: &str = "singer.decimal";
/// A number from an exact column (SQL `numeric`, `decimal`), which a destination with an
/// exact type keeps in one ([`crate::postgres::Postgres`]: `NUMERIC`); the others treat it
/// as any number. Discovery sets it (`discovery.rs`); the Python sources did not.
pub const FORMAT_EXACT_NUMBER: &str = "decimal";

/// How a dialect turns a Singer type into a column type (`convert_column_type`): None
/// for a type it does not know, which becomes the string type.
pub trait Dialect {
    fn string_type(&self) -> &str;
    fn convert(&self, singer_type: &str, settings: &PyValue) -> Option<String>;
    fn array_type(&self, item_type_converted: &str) -> String;
    /// Added to every array's item types when set (`array_default_item_type`).
    fn array_default_item_type(&self) -> Option<&str> {
        None
    }
}

/// One column of a stream, typed.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    /// The column's schema (a dict), with the `format` an `anyOf` lent it.
    pub settings: PyValue,
    /// The first non-null Singer type (`array`'s second type when it has one).
    pub singer_type: String,
    pub type_converted: String,
    pub item_type: Option<String>,
    pub item_type_converted: Option<String>,
    /// An exact column's declared scale (`multipleOf` 10^-s), for writers that write a
    /// number's text: the float 1.1 of a column of scale 2 is written 1.10.
    pub scale: Option<u8>,
}

impl Column {
    pub fn is_array(&self) -> bool {
        self.singer_type == "array"
    }

    pub fn format(&self) -> Option<&str> {
        self.settings.get("format").and_then(PyValue::as_str)
    }

    pub fn is_datetime(&self) -> bool {
        self.format() == Some(FORMAT_DATETIME)
    }

    /// The Singer types the column's schema names, `anyOf` included.
    pub fn declared_types(&self) -> Vec<String> {
        let mut types = types_of(self.settings.get("type"));
        for option in self
            .settings
            .get("anyOf")
            .and_then(PyValue::as_list)
            .unwrap_or_default()
        {
            types.extend(types_of(option.get("type")));
        }
        types
    }
}

/// A type name, or a list of them, as a list.
pub fn types_of(value: Option<&PyValue>) -> Vec<String> {
    match value {
        Some(PyValue::Str(s)) => vec![s.clone()],
        Some(PyValue::List(items)) => items
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

/// The columns of a schema's `properties`, in order. A column that allows any value is an
/// `object`; one whose types are all null is refused by name, where Python fails with an
/// `IndexError`.
pub fn columns(schema: &PyValue, dialect: &dyn Dialect) -> Result<Vec<Column>, SingerError> {
    let properties = schema
        .get("properties")
        .and_then(PyValue::as_dict)
        .ok_or_else(|| SingerError::Invalid("A stream schema has no properties.".into()))?;
    let string_type = dialect.string_type().to_string();
    let mut out = Vec::with_capacity(properties.len());
    for (name, settings) in properties {
        let mut settings = match settings {
            PyValue::Dict(_) => settings.clone(),
            _ => PyValue::Dict(Vec::new()),
        };
        let mut types = types_of(settings.get("type"));
        let mut array_item_types: Vec<String> = Vec::new();
        let any_of: Vec<PyValue> = settings
            .get("anyOf")
            .and_then(PyValue::as_list)
            .map(<[PyValue]>::to_vec)
            .unwrap_or_default();
        for option in &any_of {
            if settings.get("format").is_none()
                && let Some(format) = option.get("format")
            {
                settings.set("format", format.clone());
            }
            types.extend(types_of(option.get("type")));
            let items: Vec<PyValue> = match option.get("items") {
                Some(PyValue::List(items)) => items.clone(),
                Some(item) if item.truthy() => vec![item.clone()],
                _ => Vec::new(),
            };
            for item in items {
                array_item_types.extend(types_of(item.get("type")));
            }
        }
        let any_value = settings.get("type").is_none()
            && (any_of.is_empty() || any_of.iter().any(|o| o.get("type").is_none()));
        if any_value && types.iter().all(|t| t == "null") {
            types.push("object".to_string());
        }
        let non_null: Vec<&String> = types.iter().filter(|t| t.as_str() != "null").collect();
        let Some(first) = non_null.first() else {
            return Err(SingerError::Invalid(format!(
                "Column {name} has no type in the stream schema."
            )));
        };
        let mut singer_type = (*first).clone();
        if singer_type == "array" && non_null.len() >= 2 {
            singer_type.clone_from(non_null[1]);
        }
        // Unlike Python (text), a `singer.decimal` string is an exact number where the
        // dialect has one (SINGER_GAPS F2); elsewhere it stays text.
        if singer_type == "string"
            && settings.get("format").and_then(PyValue::as_str) == Some(FORMAT_DECIMAL)
            && dialect.convert("decimal", &settings).is_some()
        {
            singer_type = "decimal".to_string();
        }
        let mut item_type = None;
        let mut item_type_converted = None;
        let mut type_converted;
        if singer_type == "array" {
            let mut item_types: Vec<String> = array_item_types
                .into_iter()
                .filter(|t| t != "null")
                .collect();
            let items = settings.get("items");
            item_types.extend(
                types_of(items.and_then(|i| i.get("type")))
                    .into_iter()
                    .filter(|t| t != "null" && t != "array"),
            );
            match items
                .and_then(|i| i.get("items"))
                .and_then(|i| i.get("type"))
            {
                // Python adds a list's names, and a string's letters (`list += str`).
                Some(PyValue::Str(s)) => item_types.extend(s.chars().map(String::from)),
                Some(PyValue::List(list)) => {
                    item_types.extend(list.iter().filter_map(|v| v.as_str().map(str::to_string)));
                }
                _ => {}
            }
            if let Some(default) = dialect.array_default_item_type() {
                item_types.push(default.to_string());
            }
            if let Some(first_item) = item_types.first() {
                let converted = dialect.convert(first_item, &settings);
                type_converted = dialect.array_type(converted.as_deref().unwrap_or("None"));
                item_type = Some(first_item.clone());
                item_type_converted = converted;
            } else {
                type_converted = dialect.convert(&singer_type, &settings).unwrap_or_default();
            }
            if item_type_converted.as_deref().is_none_or(str::is_empty) {
                item_type_converted = Some(string_type.clone());
            }
        } else {
            type_converted = dialect.convert(&singer_type, &settings).unwrap_or_default();
        }
        if type_converted.is_empty() {
            type_converted = string_type.clone();
        }
        let scale = match crate::pandas::exact_form(&settings) {
            Some(crate::pandas::Exact::Decimal(scale)) => Some(scale),
            _ => None,
        };
        out.push(Column {
            name: name.clone(),
            settings,
            singer_type,
            type_converted,
            item_type,
            item_type_converted,
            scale,
        });
    }
    Ok(out)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::postgres::Postgres;

    pub(crate) fn schema(name: &str) -> PyValue {
        let all = PyValue::parse(include_str!("../tests/golden/schemas.json")).unwrap();
        all.get(name).unwrap().clone()
    }

    #[test]
    fn postgres_types_match_python() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/postgres_types.json")).unwrap();
        for (name, expected) in fixtures.as_object().unwrap() {
            let result = columns(&schema(name), &Postgres);
            if name == "untyped_column" {
                // On purpose: `{}` allows any value, a JSON column (Python: IndexError).
                assert!(expected.get("error").is_some());
                let found = result.unwrap();
                assert_eq!(found[1].name, "nothing");
                assert_eq!(found[1].singer_type, "object");
                assert_eq!(found[1].type_converted, "JSONB");
                continue;
            }
            let found = result.unwrap();
            assert_eq!(found.len(), expected.as_object().unwrap().len(), "{name}");
            for column in found {
                let want = &expected[&column.name];
                let at = format!("{name}.{}", column.name);
                assert_eq!(column.singer_type, want["type"], "{at}");
                assert_eq!(column.type_converted, want["type_converted"], "{at}");
                assert_eq!(
                    column.item_type.as_deref(),
                    want["item_type"].as_str(),
                    "{at}"
                );
                assert_eq!(
                    column.item_type_converted.as_deref(),
                    want["item_type_converted"].as_str(),
                    "{at}"
                );
            }
        }
    }

    #[test]
    fn a_column_that_allows_any_value_is_json_and_one_of_nulls_is_refused() {
        // tap-mongodb's schemas: `{}` and `anyOf` with `{}`; a typed option still wins.
        let schema = PyValue::parse(
            r#"{"properties": {"doc": {"anyOf": [{}]}, "tags": {}, "price": {"anyOf": [{"type": "number", "multipleOf": 1E-34}, {}]}, "at": {"anyOf": [{"type": "string", "format": "date-time"}, {}]}}}"#,
        )
        .unwrap();
        let found: Vec<(String, String)> = columns(&schema, &Postgres)
            .unwrap()
            .into_iter()
            .map(|c| (c.name, c.type_converted))
            .collect();
        assert_eq!(
            found,
            [
                ("doc".to_string(), "JSONB".to_string()),
                ("tags".to_string(), "JSONB".to_string()),
                ("price".to_string(), "DOUBLE PRECISION".to_string()),
                ("at".to_string(), "TIMESTAMPTZ".to_string()),
            ]
        );
        let nulls = PyValue::parse(r#"{"properties": {"n": {"type": ["null"]}}}"#).unwrap();
        assert!(
            columns(&nulls, &Postgres)
                .unwrap_err()
                .to_string()
                .contains("Column n has no type")
        );
    }

    #[test]
    fn a_singer_decimal_is_an_exact_number_where_the_dialect_has_one() {
        struct NoDecimal;
        impl Dialect for NoDecimal {
            fn string_type(&self) -> &'static str {
                "TEXT"
            }
            fn convert(&self, singer_type: &str, settings: &PyValue) -> Option<String> {
                (singer_type != "decimal").then(|| Postgres.convert(singer_type, settings))?
            }
            fn array_type(&self, item: &str) -> String {
                Postgres.array_type(item)
            }
        }
        // Google Ads' schemas, and Google Sheets' (a string or integer).
        let schema = PyValue::parse(
            r#"{"properties": {"score": {"type": ["null", "string"], "format": "singer.decimal"}, "cell": {"type": ["null", "string", "integer"], "format": "singer.decimal"}, "name": {"type": ["null", "string"]}}}"#,
        )
        .unwrap();
        let typed = |dialect: &dyn Dialect| -> Vec<(String, String)> {
            columns(&schema, dialect)
                .unwrap()
                .into_iter()
                .map(|c| (c.singer_type, c.type_converted))
                .collect()
        };
        let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
        assert_eq!(
            typed(&Postgres),
            [
                pair("decimal", "NUMERIC"),
                pair("decimal", "NUMERIC"),
                pair("string", "TEXT")
            ]
        );
        assert_eq!(
            typed(&crate::mysql::MySql)[0],
            pair("decimal", "DECIMAL(65,30)")
        );
        assert_eq!(typed(&NoDecimal)[0], pair("string", "TEXT"));
    }

    #[test]
    fn columns_keep_the_schemas_order() {
        let names: Vec<String> = columns(&schema("common"), &Postgres)
            .unwrap()
            .into_iter()
            .map(|c| c.name)
            .collect();
        assert_eq!(
            names,
            [
                "id",
                "name",
                "price",
                "active",
                "created_at",
                "payload",
                "uuid"
            ]
        );
    }
}
