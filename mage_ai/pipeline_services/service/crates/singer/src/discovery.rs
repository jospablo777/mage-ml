//! Discovery as the SQL sources do it (`sources/sql/base.py`): the catalog built from the
//! rows of their column query, the streams `--discover_streams` lists, and the text
//! `--discover` prints (`json.dump(catalog, indent=2`)). `tests/golden/discovery.json` holds
//! what the Python sources give for the same rows.

use crate::PyValue;
use crate::schema::FORMAT_EXACT_NUMBER;
use std::fmt::Write as _;

/// One row of a discovery query: `TABLE_NAME`, `COLUMN_DEFAULT`, `COLUMN_KEY`, `COLUMN_NAME`,
/// `DATA_TYPE` (`COLUMN_TYPE` on MySQL), `IS_NULLABLE`.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnRow {
    pub table: String,
    pub default: Option<String>,
    pub key: Option<String>,
    pub name: String,
    pub data_type: String,
    pub nullable: Option<String>,
}

fn quoted_names(streams: Option<&[String]>) -> Option<String> {
    let streams = streams.filter(|s| !s.is_empty())?;
    Some(
        streams
            .iter()
            .map(|n| format!("'{n}'"))
            .collect::<Vec<_>>()
            .join(", "),
    )
}

/// The PostgreSQL source's discovery query (`build_discover_query`), as the same text.
pub fn postgres_query(schema: &str, streams: Option<&[String]>) -> String {
    let mut query = format!(
        r"
WITH unnested_constraints AS (
    SELECT
        conrelid,
        UNNEST(conkey) AS conkey,
        contype
    FROM
        pg_constraint
)

SELECT DISTINCT
    pg_class.relname AS table_name,
    pg_get_expr(pg_attrdef.adbin, pg_attrdef.adrelid) AS column_default,
    CASE
        WHEN contype = 'p'
            THEN 'PRIMARY KEY'
        WHEN contype = 'f'
            THEN 'FOREIGN KEY'
        WHEN contype = 'u'
            THEN 'UNIQUE'
    END AS column_key,
    pg_attribute.attname AS column_name,
    format_type(pg_attribute.atttypid, pg_attribute.atttypmod) AS data_type,
    CASE
        WHEN pg_attribute.attnotnull
            THEN 'NO'
        WHEN NOT pg_attribute.attnotnull
            THEN 'YES'
    END AS is_nullable,
    pg_attribute.attnum AS column_position
FROM pg_class
LEFT JOIN
    pg_namespace ON pg_class.relnamespace = pg_namespace.oid
LEFT JOIN
    pg_attribute ON pg_class.oid = pg_attribute.attrelid
LEFT JOIN
    unnested_constraints ON pg_class.oid = unnested_constraints.conrelid
        AND pg_attribute.attnum = unnested_constraints.conkey
LEFT JOIN
    pg_attrdef ON pg_class.oid = pg_attrdef.adrelid
        AND pg_attribute.attnum = pg_attrdef.adnum
WHERE
  pg_attribute.attnum > -1
    AND pg_attribute.attisdropped = 'f'
    AND pg_class.relkind IN ('r', 'v', 'm', 'f')
    AND nspname = '{schema}'
        "
    );
    if let Some(names) = quoted_names(streams) {
        let _ = write!(query, "\nAND pg_class.relname IN ({names})");
    }
    // Python's query had no order: its streams and columns came in whatever order the
    // server's DISTINCT left them, which differed between servers. Tables by name, columns
    // as the table has them.
    query.push_str("\nORDER BY table_name, column_position, column_key NULLS FIRST");
    query
}

/// The MySQL source's discovery query, as the same text.
pub fn mysql_query(database: &str, streams: Option<&[String]>) -> String {
    let mut query = format!(
        r"
SELECT
    TABLE_NAME
    , COLUMN_DEFAULT
    , COLUMN_KEY
    , COLUMN_NAME
    , COLUMN_TYPE
    , IS_NULLABLE
FROM information_schema.columns
WHERE table_schema = '{database}'
        "
    );
    if let Some(names) = quoted_names(streams) {
        let _ = write!(query, "\nAND TABLE_NAME IN ({names})");
    }
    // Python's query had no order either: one MySQL 8.4 server gave columns by name, another
    // as the table has them (I-741). Tables by name, columns as the table has them.
    query.push_str("\nORDER BY TABLE_NAME, ORDINAL_POSITION");
    query
}

fn strings(items: &[&str]) -> PyValue {
    PyValue::List(items.iter().map(|s| PyValue::Str(s.to_string())).collect())
}

/// `__column_schema`: the JSON schema types, format and properties of a column type.
fn column_schema(column_type: &str) -> (Vec<&'static str>, Option<&'static str>, bool) {
    let has = |needle: &str| column_type.contains(needle);
    if has("bool") {
        (vec!["boolean"], None, false)
    } else if column_type.starts_with("interval") || column_type.starts_with("point") {
        (vec!["string"], None, false)
    } else if has("int") || has("bigint") {
        (vec!["integer"], None, false)
    } else if has("numeric") || has("decimal") {
        // Different on purpose: an exact column says so, and a destination with an exact
        // type creates one (the Python source wrote a plain number, and PostgreSQL's
        // destination created double precision, which keeps 15 to 17 digits).
        (vec!["number"], Some(FORMAT_EXACT_NUMBER), false)
    } else if has("double") || has("float") || has("real") || has("number") {
        (vec!["number"], None, false)
    } else if has("datetime") || has("timestamp") || has("date") {
        (vec!["string"], Some("date-time"), false)
    } else if has("json") || has("variant") {
        (vec!["object"], None, true)
    } else if has("uuid") {
        (vec!["string"], Some("uuid"), false)
    } else {
        (vec!["string"], None, false)
    }
}

/// The scale of an exact column a decimal128 holds: `numeric(18,2)` and `decimal(10,2)
/// unsigned` have 2. None without a declared precision (`numeric`) or with more digits
/// than 38, which object store destinations write as text.
fn exact_scale(column_type: &str) -> Option<u32> {
    let inside = column_type.split_once('(')?.1.split_once(')')?.0;
    let (precision, scale) = inside.split_once(',').unwrap_or((inside, "0"));
    let precision: u32 = precision.trim().parse().ok()?;
    let scale: u32 = scale.trim().parse().ok()?;
    (precision <= 38 && scale <= precision).then_some(scale)
}

/// `multipleOf` for a scale, as tap-postgres writes it: 0.01 for 2, 1 for 0. It carries the
/// scale to the destinations; a value of the column is always such a multiple (L-229 checks
/// it as Python does). No `maximum`: a value of 16 nines rounds to the bound as a float.
fn scale_step(scale: u32) -> PyValue {
    if scale == 0 {
        PyValue::Int("1".into())
    } else {
        PyValue::Float(format!("1e-{scale}").parse().unwrap_or(1.0))
    }
}

/// The bounds an integer column's type sets on its values.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bounds {
    None,
    /// `minimum` 0: an unsigned column.
    Unsigned,
    /// `minimum` 0 and `maximum` 2^64 - 1: a `bigint unsigned`, past a signed 64-bit integer,
    /// so a destination such as PostgreSQL makes a column wide enough for it.
    UnsignedBig,
}

impl Bounds {
    fn of(types: &[&str], column_type: &str) -> Self {
        if !types.contains(&"integer") || !column_type.contains("unsigned") {
            Self::None
        } else if column_type.starts_with("bigint") {
            Self::UnsignedBig
        } else {
            Self::Unsigned
        }
    }
}

/// A property as singer's `Schema.to_dict` writes it: properties, items, then minimum,
/// maximum, format and type in its fixed order.
fn property(
    types: &[&str],
    format: Option<&str>,
    object: bool,
    bounds: Bounds,
    items: Option<PyValue>,
    multiple_of: Option<PyValue>,
) -> PyValue {
    let mut fields = Vec::new();
    if object {
        fields.push(("properties".to_string(), PyValue::Dict(Vec::new())));
    }
    if let Some(items) = items {
        fields.push(("items".to_string(), items));
    }
    if bounds != Bounds::None {
        fields.push(("minimum".to_string(), PyValue::Int("0".into())));
    }
    if bounds == Bounds::UnsignedBig {
        fields.push(("maximum".to_string(), PyValue::Int(u64::MAX.to_string())));
    }
    if let Some(step) = multiple_of {
        fields.push(("multipleOf".to_string(), step));
    }
    if let Some(format) = format {
        fields.push(("format".to_string(), PyValue::Str(format.into())));
    }
    fields.push(("type".to_string(), strings(types)));
    PyValue::Dict(fields)
}

/// One stream's catalog entry from its rows (`discover` and `get_standard_metadata`).
fn entry(stream: &str, rows: &[&ColumnRow]) -> PyValue {
    let mut properties: Vec<(String, PyValue)> = Vec::new();
    let mut unique: Vec<String> = Vec::new();
    for row in rows {
        let column_type = row.data_type.to_lowercase();
        if let Some(key) = &row.key
            && (key.contains("PRI") || key == "UNIQUE")
        {
            unique.push(row.name.clone());
        }
        let mut types: Vec<&str> = Vec::new();
        if row.nullable.as_deref() == Some("YES") {
            types.push("null");
        }
        let value = if let Some(item_type) = column_type.strip_suffix("[]") {
            // PostgreSQL arrays: lists of their element type.
            let (item_types, item_format, _) = column_schema(item_type);
            types.push("array");
            let mut all = vec!["null"];
            all.extend(item_types);
            let items = property(&all, item_format, false, Bounds::None, None, None);
            property(&types, None, false, Bounds::None, Some(items), None)
        } else if column_type == "sql_variant" {
            // SQL Server's sql_variant holds a value of any base type: any value, a JSON
            // column in the destinations (SINGER_GAPS D1).
            PyValue::Dict(Vec::new())
        } else {
            let (more, format, object) = column_schema(&column_type);
            types.extend(more);
            let bounds = Bounds::of(&types, &column_type);
            let step = (format == Some(FORMAT_EXACT_NUMBER))
                .then(|| exact_scale(&column_type))
                .flatten()
                .map(scale_step);
            property(&types, format, object, bounds, None, step)
        };
        // A column a second row names again replaces its schema in place.
        match properties.iter_mut().find(|(n, _)| *n == row.name) {
            Some(existing) => existing.1 = value,
            None => properties.push((row.name.clone(), value)),
        }
    }
    let keys = PyValue::List(unique.iter().map(|k| PyValue::Str(k.clone())).collect());
    let mut metadata = vec![PyValue::Dict(vec![
        ("breadcrumb".into(), PyValue::List(Vec::new())),
        (
            "metadata".into(),
            PyValue::Dict(vec![
                ("table-key-properties".into(), keys.clone()),
                (
                    "forced-replication-method".into(),
                    PyValue::Str("FULL_TABLE".into()),
                ),
                ("valid-replication-keys".into(), PyValue::List(Vec::new())),
                ("inclusion".into(), PyValue::Str("available".into())),
                ("schema-name".into(), PyValue::Str(stream.into())),
            ]),
        ),
    ])];
    for (name, _) in &properties {
        let inclusion = if unique.contains(name) {
            "automatic"
        } else {
            "available"
        };
        metadata.push(PyValue::Dict(vec![
            ("breadcrumb".into(), strings(&["properties", name])),
            (
                "metadata".into(),
                PyValue::Dict(vec![("inclusion".into(), PyValue::Str(inclusion.into()))]),
            ),
        ]));
    }
    let mut fields = vec![
        ("tap_stream_id".to_string(), PyValue::Str(stream.into())),
        (
            "replication_method".into(),
            PyValue::Str("FULL_TABLE".into()),
        ),
        ("key_properties".into(), keys.clone()),
        (
            "schema".into(),
            PyValue::Dict(vec![
                ("properties".into(), PyValue::Dict(properties)),
                ("type".into(), PyValue::Str("object".into())),
            ]),
        ),
        ("stream".into(), PyValue::Str(stream.into())),
        ("metadata".into(), PyValue::List(metadata)),
        ("auto_add_new_fields".into(), PyValue::Bool(false)),
        (
            "unique_conflict_method".into(),
            PyValue::Str("UPDATE".into()),
        ),
    ];
    if !unique.is_empty() {
        fields.push(("unique_constraints".into(), keys));
    }
    PyValue::Dict(fields)
}

/// The catalog of the rows' tables, in the order their tables first appear.
pub fn catalog(rows: &[ColumnRow]) -> PyValue {
    let mut tables: Vec<(&str, Vec<&ColumnRow>)> = Vec::new();
    for row in rows {
        match tables.iter_mut().find(|(t, _)| *t == row.table) {
            Some((_, group)) => group.push(row),
            None => tables.push((row.table.as_str(), vec![row])),
        }
    }
    PyValue::Dict(vec![(
        "streams".into(),
        PyValue::List(tables.iter().map(|(t, rows)| entry(t, rows)).collect()),
    )])
}

/// `--discover_streams`: each table as `{"stream", "tap_stream_id"}`.
pub fn stream_list(rows: &[ColumnRow]) -> PyValue {
    let mut seen: Vec<&str> = Vec::new();
    for row in rows {
        if !seen.contains(&row.table.as_str()) {
            seen.push(&row.table);
        }
    }
    PyValue::List(
        seen.into_iter()
            .map(|t| {
                PyValue::Dict(vec![
                    ("stream".into(), PyValue::Str(t.into())),
                    ("tap_stream_id".into(), PyValue::Str(t.into())),
                ])
            })
            .collect(),
    )
}

/// The streams of `catalog` with `auto_add_new_fields` on.
pub fn streams_adding_fields(catalog: &PyValue) -> Vec<String> {
    catalog
        .get("streams")
        .and_then(PyValue::as_list)
        .unwrap_or_default()
        .iter()
        .filter(|s| s.get("auto_add_new_fields").is_some_and(PyValue::truthy))
        .filter_map(|s| s.get("tap_stream_id").and_then(PyValue::as_str))
        .map(str::to_string)
        .collect()
}

/// `CatalogEntry.update_schema` for each of those streams: the columns `discovered` has
/// and the stream lacks are added to its schema, in their order, with their metadata
/// selected.
pub fn add_new_fields(catalog: &mut PyValue, discovered: &PyValue) {
    let found = discovered
        .get("streams")
        .and_then(PyValue::as_list)
        .unwrap_or_default();
    let PyValue::Dict(top) = catalog else {
        return;
    };
    let Some((_, PyValue::List(streams))) = top.iter_mut().find(|(k, _)| k == "streams") else {
        return;
    };
    for stream in streams.iter_mut() {
        if !stream
            .get("auto_add_new_fields")
            .is_some_and(PyValue::truthy)
        {
            continue;
        }
        let id = stream.get("tap_stream_id").cloned();
        let Some(new) = found.iter().find(|s| s.get("tap_stream_id") == id.as_ref()) else {
            continue;
        };
        let new_properties = new
            .get("schema")
            .and_then(|s| s.get("properties"))
            .and_then(PyValue::as_dict)
            .unwrap_or_default();
        let new_metadata = new
            .get("metadata")
            .and_then(PyValue::as_list)
            .unwrap_or_default();
        let mut added: Vec<(String, PyValue)> = Vec::new();
        let mut metadata: Vec<PyValue> = Vec::new();
        {
            let current = stream.get("schema").and_then(|s| s.get("properties"));
            for (name, property) in new_properties {
                if current.and_then(|p| p.get(name)).is_some() {
                    continue;
                }
                added.push((name.clone(), property.clone()));
                if let Some(entry) = new_metadata.iter().find(|m| {
                    m.get("breadcrumb")
                        .and_then(PyValue::as_list)
                        .is_some_and(|b| {
                            b.len() == 2
                                && b[0].as_str() == Some("properties")
                                && b[1].as_str() == Some(name)
                        })
                }) {
                    let mut entry = entry.clone();
                    if let PyValue::Dict(fields) = &mut entry
                        && let Some((_, inner)) = fields.iter_mut().find(|(k, _)| k == "metadata")
                    {
                        inner.set("selected", PyValue::Bool(true));
                    }
                    metadata.push(entry);
                }
            }
        }
        if added.is_empty() {
            continue;
        }
        if let PyValue::Dict(fields) = stream {
            for (key, value) in fields.iter_mut() {
                match (key.as_str(), value) {
                    ("schema", PyValue::Dict(schema)) => {
                        match schema.iter_mut().find(|(k, _)| k == "properties") {
                            Some((_, PyValue::Dict(properties))) => {
                                properties.extend(added.clone());
                            }
                            _ => schema.push(("properties".into(), PyValue::Dict(added.clone()))),
                        }
                    }
                    ("metadata", PyValue::List(items)) => items.extend(metadata.clone()),
                    _ => {}
                }
            }
        }
    }
}

/// `json.dumps(value, indent=2)`: ASCII escapes, one item a line.
pub fn dumps_indented(value: &PyValue) -> String {
    let mut out = String::new();
    write_indented(value, 0, &mut out);
    out
}

fn write_indented(value: &PyValue, depth: usize, out: &mut String) {
    let pad = |depth: usize, out: &mut String| {
        out.push('\n');
        out.push_str(&"  ".repeat(depth));
    };
    match value {
        PyValue::List(items) if !items.is_empty() => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                pad(depth + 1, out);
                write_indented(item, depth + 1, out);
            }
            pad(depth, out);
            out.push(']');
        }
        PyValue::Dict(fields) if !fields.is_empty() => {
            out.push('{');
            for (i, (key, item)) in fields.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                pad(depth + 1, out);
                out.push_str(&PyValue::Str(key.clone()).dumps());
                out.push_str(": ");
                write_indented(item, depth + 1, out);
            }
            pad(depth, out);
            out.push('}');
        }
        other => out.push_str(&other.dumps()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A catalog as the Python sources wrote it: without the exact-number format and its
    /// scale, and without a `bigint unsigned`'s maximum.
    fn without_intended_differences(value: PyValue) -> PyValue {
        let unsigned_bigint_max = PyValue::Int(u64::MAX.to_string());
        match value {
            PyValue::Dict(pairs) => PyValue::Dict(
                pairs
                    .into_iter()
                    .filter(|(k, v)| {
                        !(k == "format" && v.as_str() == Some(FORMAT_EXACT_NUMBER)
                            || k == "multipleOf"
                            || k == "maximum" && *v == unsigned_bigint_max)
                    })
                    .map(|(k, v)| (k, without_intended_differences(v)))
                    .collect(),
            ),
            PyValue::List(items) => PyValue::List(
                items
                    .into_iter()
                    .map(without_intended_differences)
                    .collect(),
            ),
            other => other,
        }
    }

    /// Unsigned integers have a minimum of 0, and a `bigint unsigned` the maximum it holds
    /// too, past a signed 64-bit integer: PostgreSQL's destination made it BIGINT and failed
    /// on 18446744073709551615.
    #[test]
    fn unsigned_integers_carry_their_bounds() {
        let catalog = catalog(&[
            row("t", "big", "bigint unsigned"),
            row("t", "old", "bigint(20) unsigned"),
            row("t", "small", "int unsigned"),
            row("t", "signed", "bigint"),
        ]);
        let properties = catalog.get("streams").and_then(|s| s.as_list()).unwrap()[0]
            .get("schema")
            .and_then(|s| s.get("properties"))
            .cloned()
            .unwrap();
        let big = r#"{"minimum": 0, "maximum": 18446744073709551615, "type": ["null", "integer"]}"#;
        for (name, schema) in [
            ("big", big),
            ("old", big),
            ("small", r#"{"minimum": 0, "type": ["null", "integer"]}"#),
            ("signed", r#"{"type": ["null", "integer"]}"#),
        ] {
            assert_eq!(properties.get(name).unwrap().dumps(), schema, "{name}");
        }
    }

    /// An exact column with a declared precision of 38 or fewer digits carries its scale
    /// as `multipleOf`, where singer's `Schema.to_dict` puts it; one without a precision, or
    /// with more digits, does not (object stores write it as text).
    #[test]
    fn exact_columns_carry_their_scale() {
        let catalog = catalog(&[
            row("t", "price", "numeric(18,2)"),
            row("t", "units", "decimal(10,0) unsigned"),
            row("t", "free", "numeric"),
            row("t", "huge", "numeric(50,2)"),
            row("t", "money", "decimal(19,4)"),
        ]);
        let properties = catalog.get("streams").and_then(|s| s.as_list()).unwrap()[0]
            .get("schema")
            .and_then(|s| s.get("properties"))
            .cloned()
            .unwrap();
        for (name, schema) in [
            (
                "price",
                r#"{"multipleOf": 0.01, "format": "decimal", "type": ["null", "number"]}"#,
            ),
            (
                "units",
                r#"{"multipleOf": 1, "format": "decimal", "type": ["null", "number"]}"#,
            ),
            (
                "free",
                r#"{"format": "decimal", "type": ["null", "number"]}"#,
            ),
            (
                "huge",
                r#"{"format": "decimal", "type": ["null", "number"]}"#,
            ),
            (
                "money",
                r#"{"multipleOf": 0.0001, "format": "decimal", "type": ["null", "number"]}"#,
            ),
        ] {
            assert_eq!(properties.get(name).unwrap().dumps(), schema, "{name}");
        }
    }

    /// Exact columns are numbers with the exact-number format; floats are plain numbers.
    #[test]
    fn exact_columns_say_so() {
        for exact in ["numeric", "numeric(18,2)", "decimal", "decimal(10,0)"] {
            assert_eq!(
                column_schema(exact),
                (vec!["number"], Some(FORMAT_EXACT_NUMBER), false),
                "{exact}"
            );
        }
        for float in ["double precision", "real", "float", "double"] {
            assert_eq!(
                column_schema(float),
                (vec!["number"], None, false),
                "{float}"
            );
        }
        let catalog = catalog(&[row("t", "amount", "numeric"), row("t", "rate", "real")]);
        let properties = catalog.get("streams").and_then(|s| s.as_list()).unwrap()[0]
            .get("schema")
            .and_then(|s| s.get("properties"))
            .cloned()
            .unwrap();
        assert_eq!(
            properties.get("amount").unwrap().dumps(),
            r#"{"format": "decimal", "type": ["null", "number"]}"#
        );
        assert_eq!(
            properties.get("rate").unwrap().dumps(),
            r#"{"type": ["null", "number"]}"#
        );
    }

    fn row(table: &str, name: &str, data_type: &str) -> ColumnRow {
        ColumnRow {
            table: table.into(),
            default: None,
            key: None,
            name: name.into(),
            data_type: data_type.into(),
            nullable: Some("YES".into()),
        }
    }

    #[test]
    fn new_columns_are_added_selected_to_streams_that_ask() {
        let old = vec![row("t", "a", "integer"), row("u", "a", "integer")];
        let mut user = catalog(&old);
        // The user's catalog: t adds new fields, u does not; a's schema was edited.
        if let PyValue::Dict(top) = &mut user
            && let Some((_, PyValue::List(streams))) = top.iter_mut().find(|(k, _)| k == "streams")
        {
            streams[0].set("auto_add_new_fields", PyValue::Bool(true));
        }
        assert_eq!(streams_adding_fields(&user), ["t"]);
        let now = catalog(&[
            row("t", "a", "text"),
            row("t", "b", "text"),
            row("t", "c", "jsonb"),
            row("u", "a", "integer"),
            row("u", "b", "text"),
        ]);
        add_new_fields(&mut user, &now);
        let t = &user.get("streams").unwrap().as_list().unwrap()[0];
        let properties = t.get("schema").unwrap().get("properties").unwrap();
        assert_eq!(
            properties.dumps(),
            r#"{"a": {"type": ["null", "integer"]}, "b": {"type": ["null", "string"]}, "c": {"properties": {}, "type": ["null", "object"]}}"#
        );
        let metadata = t.get("metadata").unwrap().as_list().unwrap();
        assert_eq!(
            metadata.last().unwrap().dumps(),
            r#"{"breadcrumb": ["properties", "c"], "metadata": {"inclusion": "available", "selected": true}}"#
        );
        let u = &user.get("streams").unwrap().as_list().unwrap()[1];
        assert!(
            u.get("schema")
                .unwrap()
                .get("properties")
                .unwrap()
                .get("b")
                .is_none()
        );
    }

    fn text(v: &serde_json::Value) -> Option<String> {
        v.as_str().map(str::to_string)
    }

    #[test]
    fn discovery_is_what_the_python_sources_give() {
        let golden: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/discovery.json")).unwrap();
        for (name, case) in golden.as_object().unwrap() {
            let streams: Option<Vec<String>> = case["streams"]
                .as_array()
                .map(|s| s.iter().map(|v| v.as_str().unwrap().to_string()).collect());
            let config = &case["config"];
            let (query_all, query_some) = if case["source"] == "postgresql" {
                let schema = config["schema"].as_str().unwrap();
                (
                    postgres_query(schema, None),
                    postgres_query(schema, streams.as_deref()),
                )
            } else {
                let database = config["database"].as_str().unwrap();
                (
                    mysql_query(database, None),
                    mysql_query(database, streams.as_deref()),
                )
            };
            // Python's query, with the order the engine adds.
            let ordered = |python: &str| {
                if case["source"] != "postgresql" {
                    return format!("{python}\nORDER BY TABLE_NAME, ORDINAL_POSITION");
                }
                python.replace(
                    "    END AS is_nullable\nFROM",
                    "    END AS is_nullable,\n    pg_attribute.attnum AS column_position\nFROM",
                ) + "\nORDER BY table_name, column_position, column_key NULLS FIRST"
            };
            // --discover asks for the selected streams, --discover_streams for all.
            assert_eq!(
                ordered(case["queries"][0].as_str().unwrap()),
                query_some,
                "{name}: query"
            );
            assert_eq!(
                ordered(case["queries"][1].as_str().unwrap()),
                query_all,
                "{name}: query"
            );
            let rows: Vec<ColumnRow> = case["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| ColumnRow {
                    table: text(&r[0]).unwrap(),
                    default: text(&r[1]),
                    key: text(&r[2]),
                    name: text(&r[3]).unwrap(),
                    data_type: text(&r[4]).unwrap(),
                    nullable: text(&r[5]),
                })
                .collect();
            let answer = |query: &str| -> Vec<ColumnRow> {
                let named = query.contains("relname IN (") || query.contains("TABLE_NAME IN (");
                rows.iter()
                    .filter(|r| !named || query.contains(&format!("'{}'", r.table)))
                    .cloned()
                    .collect()
            };
            // The recordings are the Python sources': without the exact-number format and a
            // bigint unsigned's maximum, which this discovery adds on purpose
            // (exact_columns_say_so, unsigned_integers_carry_their_bounds).
            assert_eq!(
                dumps_indented(&without_intended_differences(catalog(&answer(&query_some)))),
                case["discover"].as_str().unwrap(),
                "{name}: --discover"
            );
            assert_eq!(
                stream_list(&answer(&query_all)).dumps(),
                case["discover_streams"].as_str().unwrap(),
                "{name}: --discover_streams"
            );
        }
    }
}
