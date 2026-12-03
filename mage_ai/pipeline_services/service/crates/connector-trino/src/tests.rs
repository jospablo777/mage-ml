use mage_singer::PyValue;
use mage_singer::schema::columns;

use crate::singer_destination::tests_support::{lake_dialect, trino_dialect, value};

fn schema(text: &str) -> PyValue {
    PyValue::parse(text).unwrap()
}

#[test]
fn values_are_the_python_programs_sql() {
    let schema = schema(
        r#"{"properties": {"n": {"type": ["integer"]}, "f": {"type": ["null", "number"]},
            "b": {"type": ["boolean"]}, "s": {"type": ["string"]},
            "o": {"type": ["object"]}, "a": {"type": ["array"], "items": {"type": "string"}}}}"#,
    );
    let base = columns(&schema, trino_dialect()).unwrap();
    let at = |name: &str| base.iter().find(|c| c.name == name).unwrap();
    let v = |text: &str| PyValue::parse(text).unwrap();
    assert_eq!(value(at("n"), Some(&v("7")), false), "CAST('7' AS BIGINT)");
    assert_eq!(
        value(at("f"), Some(&v("1e300")), false),
        "CAST('1e+300' AS DOUBLE PRECISION)"
    );
    assert_eq!(
        value(at("b"), Some(&v("true")), false),
        "CAST('True' AS BOOLEAN)"
    );
    assert_eq!(
        value(at("s"), Some(&v(r#""it's""#)), false),
        "CAST('it''s' AS VARCHAR)"
    );
    assert_eq!(
        value(at("o"), Some(&v(r#"{"a": "it's"}"#)), false),
        r#"JSON '{"a": "it''s"}'"#
    );
    assert_eq!(
        value(at("a"), Some(&v(r#"["x", "it's"]"#)), false),
        r#"JSON '["x", "it''s"]'"#
    );
    assert_eq!(value(at("f"), None, false), "NULL");
    let lake = columns(&schema, lake_dialect()).unwrap();
    let at = |name: &str| lake.iter().find(|c| c.name == name).unwrap();
    assert_eq!(at("o").type_converted, "VARCHAR");
    assert_eq!(at("a").type_converted, "ARRAY<VARCHAR>");
    assert_eq!(
        value(at("o"), Some(&v(r#"{"a": 1}"#)), true),
        r#"CAST('{"a": 1}' AS VARCHAR)"#
    );
    assert_eq!(
        value(at("a"), Some(&v(r#"[{"k": 1}]"#)), true),
        r#"CAST(JSON '["{\"k\": 1}"]' AS ARRAY<VARCHAR>)"#
    );
    assert_eq!(
        value(at("a"), Some(&v("[]")), true),
        "CAST(JSON '[]' AS ARRAY<VARCHAR>)"
    );
}
