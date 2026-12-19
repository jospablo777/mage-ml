use mage_singer::PyValue;
use mage_singer::schema::columns;

use crate::singer_destination::tests_support::{dialect, value};
use crate::singer_source::{discovered_type, discovery_query, exact_money};
use crate::values::{datetime_milliseconds, end_of_day, scaled_text, value as read_value};

#[test]
fn numbers_keep_their_scale() {
    assert_eq!(scaled_text(123_456, 4), "12.3456");
    assert_eq!(scaled_text(-5, 2), "-0.05");
    assert_eq!(scaled_text(32500, 4), "3.2500");
    assert_eq!(scaled_text(7, 0), "7");
    assert_eq!(scaled_text(0, 3), "0.000");
}

#[test]
fn values_are_written_as_sql_server_reads_them() {
    let schema = PyValue::parse(
        r#"{"properties": {"n": {"type": ["null", "integer"]}, "f": {"type": ["number"]},
        "b": {"type": ["null", "boolean"]}, "s": {"type": ["null", "string"]},
        "at": {"type": ["null", "string"], "format": "date-time"},
        "o": {"type": ["null", "object"]}, "a": {"type": ["null", "array"], "items": {"type": "string"}}}}"#,
    )
    .unwrap();
    let cols = columns(&schema, dialect()).unwrap();
    let kinds: Vec<(&str, &str)> = cols
        .iter()
        .map(|c| (c.name.as_str(), c.type_converted.as_str()))
        .collect();
    assert_eq!(
        kinds,
        [
            ("n", "BIGINT"),
            ("f", "FLOAT"),
            ("b", "BIT"),
            ("s", "NVARCHAR(MAX)"),
            ("at", "DATETIMEOFFSET(6)"),
            ("o", "NVARCHAR(MAX)"),
            ("a", "NVARCHAR(MAX)"),
        ]
    );
    let of = |name: &str, v: &str| {
        let column = cols.iter().find(|c| c.name == name).unwrap();
        value(column, Some(&PyValue::parse(v).unwrap()))
    };
    assert_eq!(
        of("n", "123456789012345678901").unwrap(),
        "123456789012345678901"
    );
    assert_eq!(of("f", "1.5").unwrap(), "1.5");
    assert_eq!(of("f", "1e-07").unwrap(), "1e-07");
    assert!(of("f", "NaN").unwrap_err().to_string().contains("Column f"));
    assert_eq!(of("b", "true").unwrap(), "1");
    assert_eq!(of("s", r#""it's ñ""#).unwrap(), "N'it''s ñ'");
    assert_eq!(
        of("at", r#""2024-01-02T03:04:05.5+02:00""#).unwrap(),
        "CAST(N'2024-01-02T03:04:05.5+02:00' AS DATETIMEOFFSET(6))"
    );
    assert_eq!(
        of("o", r#"{"k": [1, "x"]}"#).unwrap(),
        r#"N'{"k": [1, "x"]}'"#
    );
    assert_eq!(of("a", r#"["a", "b"]"#).unwrap(), r#"N'["a", "b"]'"#);
    assert_eq!(value(&cols[0], None).unwrap(), "NULL");
}

#[test]
fn discovery_reads_the_schema_in_column_order() {
    let query = discovery_query("dbo", Some(&["orders".to_string(), "it's".to_string()]));
    assert!(query.contains("WHERE c.table_schema = N'dbo'"));
    assert!(query.contains("AND c.table_name IN (N'orders', N'it''s')"));
    assert!(query.ends_with("ORDER BY c.table_name, c.ordinal_position"));
    assert_eq!(discovered_type("bit"), "boolean");
    assert_eq!(discovered_type("money"), "decimal(19,4)");
    assert_eq!(discovered_type("smallmoney"), "decimal(10,4)");
    assert_eq!(discovered_type("nvarchar"), "nvarchar");
}

#[test]
fn bulk_values_take_their_columns_types() {
    use crate::bulk::{Kind, data, moment, scaled};
    use tiberius::ColumnData;
    assert_eq!(scaled("12.345", 2), Some(1235));
    assert_eq!(scaled("-0.005", 2), Some(-1));
    assert_eq!(scaled("7", 3), Some(7000));
    assert_eq!(scaled("1e-07", 8), Some(10));
    assert_eq!(scaled("x", 2), None);
    let at = moment("2024-01-02T03:04:05.5+02:00").unwrap();
    assert_eq!(at.to_rfc3339(), "2024-01-02T03:04:05.500+02:00");
    assert_eq!(
        moment("2024-01-02 03:04:05").unwrap().to_rfc3339(),
        "2024-01-02T03:04:05+00:00"
    );
    assert_eq!(
        moment("2024-01-02").unwrap().to_rfc3339(),
        "2024-01-02T00:00:00+00:00"
    );
    assert!(moment("not a date").is_none());
    let int = |v: &str| data(Kind::Int, Some(&PyValue::parse(v).unwrap()));
    assert_eq!(int("2.0").unwrap(), ColumnData::I32(Some(2)));
    assert!(int("3000000000").unwrap_err().contains("is not an int"));
    assert!(int("2.5").is_err());
    assert_eq!(
        data(Kind::Bit, Some(&PyValue::parse(r#""false""#).unwrap())).unwrap(),
        ColumnData::Bit(Some(false))
    );
    assert!(
        data(Kind::Numeric(4, 2), Some(&PyValue::parse("123.4").unwrap()))
            .unwrap_err()
            .contains("more digits than decimal(4, 2)")
    );
    assert_eq!(
        data(Kind::Text, Some(&PyValue::parse(r#"{"a": 1}"#).unwrap())).unwrap(),
        ColumnData::String(Some(r#"{"a": 1}"#.into()))
    );
    assert_eq!(data(Kind::BigInt, None).unwrap(), ColumnData::I64(None));
}

#[test]
fn date_times_are_sent_in_their_columns_digits() {
    use crate::bulk::{Kind, data};
    use tiberius::ColumnData;
    let value = PyValue::Str("2024-01-02T03:04:05.5+02:00".into());
    let ColumnData::DateTimeOffset(Some(sent)) =
        data(Kind::DateTimeOffset(6), Some(&value)).unwrap()
    else {
        panic!("a datetimeoffset")
    };
    // 01:04:05.5 UTC in microseconds, and the offset in minutes.
    assert_eq!(sent.datetime2().time().increments(), 3_845_500_000);
    assert_eq!(sent.datetime2().time().scale(), 6);
    assert_eq!(sent.offset(), 120);
    let ColumnData::Time(Some(time)) =
        data(Kind::Time(3), Some(&PyValue::Str("00:00:01.25".into()))).unwrap()
    else {
        panic!("a time")
    };
    assert_eq!((time.increments(), time.scale()), (1250, 3));
}

#[test]
fn money_columns_are_selected_as_exact_decimals() {
    let query =
        "SELECT\n[id]\n, [m]\n, [m]]x]\n, [mm]\nFROM [dbo].[t]\nWHERE [m] > 1\nORDER BY [m]";
    assert_eq!(
        exact_money(query, &["m".into(), "m]x".into()]),
        "SELECT\n[id]\n, CAST([m] AS DECIMAL(19, 4)) AS [m]\n, CAST([m]]x] AS DECIMAL(19, 4)) \
         AS [m]]x]\n, [mm]\nFROM [dbo].[t]\nWHERE [m] > 1\nORDER BY [m]"
    );
    assert_eq!(exact_money(query, &[]), query);
}

#[test]
fn datetimes_are_rounded_to_the_millisecond_as_sql_server_shows_them() {
    let at = |ms: u32, nanos: u32| {
        chrono::NaiveDate::from_ymd_opt(1753, 1, 1)
            .unwrap()
            .and_hms_nano_opt(0, 0, 0, ms * 1_000_000 + nanos)
            .unwrap()
    };
    // Ticks of 1/300 s: 1 is 3.333 ms, 2 is 6.667 ms, 299 is 996.667 ms.
    assert_eq!(datetime_milliseconds(at(3, 333_333)), at(3, 0));
    assert_eq!(datetime_milliseconds(at(6, 666_667)), at(7, 0));
    assert_eq!(datetime_milliseconds(at(996, 666_667)), at(997, 0));
    assert_eq!(datetime_milliseconds(at(0, 0)), at(0, 0));
}

#[test]
fn a_time_at_the_days_end_is_not_its_start() {
    // TIME(7) and TIME(0) of 24:00:00, as Babelfish returns '23:59:59.9999999'.
    assert!(end_of_day(864_000_000_000, 7) && end_of_day(86_400, 0));
    assert!(!end_of_day(863_999_999_999, 7));
    let data = tiberius::ColumnData::Time(Some(tiberius::time::Time::new(864_000_000_000, 7)));
    assert_eq!(
        read_value(tiberius::ColumnType::Timen, &data).unwrap(),
        PyValue::Str("24:00:00".into())
    );
    let noon = tiberius::ColumnData::Time(Some(tiberius::time::Time::new(432_000_000_000, 7)));
    assert_eq!(
        read_value(tiberius::ColumnType::Timen, &noon).unwrap(),
        PyValue::Str("12:00:00".into())
    );
}

#[test]
fn azure_ad_sign_in_is_refused_with_what_to_use_instead() {
    let config = |mode: &str| {
        PyValue::parse(&format!(
            r#"{{"host": "h", "database": "d", "username": "u", "password": "p",
            "authentication": "{mode}"}}"#
        ))
        .unwrap()
    };
    let error = crate::Settings::new(&config("ActiveDirectoryPassword"), "source")
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("ActiveDirectoryPassword is not supported"),
        "{error}"
    );
    assert!(error.contains("contained database user"), "{error}");
    assert!(crate::Settings::new(&config("SqlPassword"), "source").is_ok());
    assert!(crate::Settings::new(&config(""), "source").is_ok());
}

#[test]
fn a_number_keeps_every_digit_into_a_decimal_column() {
    // The writer reads records exactly (L-226): a number a float cannot hold comes as its
    // text, which the INSERT statements and bulk load both write as it is.
    use crate::bulk::{Kind, data};
    use tiberius::ColumnData;
    use tiberius::numeric::Numeric;
    let schema =
        PyValue::parse(r#"{"properties": {"price": {"type": ["null", "number"]}}}"#).unwrap();
    let cols = columns(&schema, dialect()).unwrap();
    for (text, digits, scaled) in [
        (
            "1234567890123456.78",
            "1234567890123456.78",
            123_456_789_012_345_678_i128,
        ),
        (
            "9999999999999999.99",
            "9999999999999999.99",
            999_999_999_999_999_999_i128,
        ),
        ("-0.07", "-0.07", -7),
    ] {
        let record = PyValue::parse_exact(&format!(r#"{{"price": {text}}}"#)).unwrap();
        let price = record.get("price");
        assert_eq!(value(&cols[0], price).unwrap(), digits);
        assert_eq!(
            data(Kind::Numeric(18, 2), price).unwrap(),
            ColumnData::Numeric(Some(Numeric::new_with_scale(scaled, 2)))
        );
    }
}
