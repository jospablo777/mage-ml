use mage_singer::PyValue;
use mage_singer::schema::columns;

use crate::singer_destination::tests_support::{lake_dialect, plain, trino_dialect, value};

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

#[test]
fn a_number_into_a_decimal_column_keeps_every_digit() {
    let schema = schema(r#"{"properties": {"f": {"type": ["null", "number"]}}}"#);
    let mut column = columns(&schema, trino_dialect()).unwrap().remove(0);
    let exact = |text: &str| PyValue::parse_exact(text).unwrap();
    // A double column: the number's text, which Trino reads as Python's float.
    assert_eq!(
        value(&column, Some(&exact("1234567890123456.78")), false),
        "CAST('1234567890123456.78' AS DOUBLE PRECISION)"
    );
    // The table's DECIMAL column: every digit, without an exponent.
    column.type_converted = "decimal(18,2)".into();
    for (number, sql) in [
        (
            "1234567890123456.78",
            "CAST('1234567890123456.78' AS decimal(18,2))",
        ),
        ("0.07", "CAST('0.07' AS decimal(18,2))"),
        ("1e-07", "CAST('0.0000001' AS decimal(18,2))"),
        ("-1.5E3", "CAST('-1500' AS decimal(18,2))"),
        ("12", "CAST('12' AS decimal(18,2))"),
    ] {
        assert_eq!(value(&column, Some(&exact(number)), false), sql, "{number}");
    }
}

#[test]
fn plain_numbers_have_no_exponent() {
    for (text, wanted) in [
        ("1.5e3", "1500"),
        ("1.5E+3", "1500"),
        ("-1.25e1", "-12.5"),
        ("1e-7", "0.0000001"),
        ("12.5e-1", "1.25"),
        ("0.5e0", "0.5"),
        ("123", "123"),
        ("1e2000", "1e2000"),
    ] {
        assert_eq!(plain(text), wanted, "{text}");
    }
}
