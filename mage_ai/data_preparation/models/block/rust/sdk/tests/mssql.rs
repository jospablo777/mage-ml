//! `mage::mssql` against a server: `MAGE_TEST_MSSQL_HOST`, `MAGE_TEST_MSSQL_PORT`,
//! `MAGE_TEST_MSSQL_USER`, `MAGE_TEST_MSSQL_PASSWORD` and `MAGE_TEST_MSSQL_DATABASE` (the
//! integration tests' Babelfish). Skipped when `MAGE_TEST_MSSQL_HOST` is not set.
#![cfg(feature = "mssql")]

use std::collections::HashMap;

use mage::mssql::{MsSql, WritePolicy};
use mage::prelude::*;

fn client() -> Option<MsSql> {
    let host = std::env::var("MAGE_TEST_MSSQL_HOST").ok()?;
    let get = |key: &str, default: &str| std::env::var(key).unwrap_or_else(|_| default.into());
    let settings: HashMap<String, String> = [
        ("MSSQL_HOST", host),
        ("MSSQL_PORT", get("MAGE_TEST_MSSQL_PORT", "1433")),
        ("MSSQL_USER", get("MAGE_TEST_MSSQL_USER", "babelfish_user")),
        ("MSSQL_PASSWORD", get("MAGE_TEST_MSSQL_PASSWORD", "")),
        ("MSSQL_DATABASE", get("MAGE_TEST_MSSQL_DATABASE", "master")),
        ("MSSQL_SCHEMA", "dbo".into()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    Some(MsSql::connect_settings(&settings).expect("a connection"))
}

fn table(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}_{}_{}", std::process::id(), nanos % 1_000_000_000)
}

#[test]
fn queries_read_typed_columns() {
    let Some(mut db) = client() else { return };
    let frame = db
        .query(
            "SET NOCOUNT ON; SELECT
                CAST(1 AS TINYINT) AS tiny, CAST(-2 AS SMALLINT) AS small, CAST(3 AS INT) AS i,
                CAST(9007199254740993 AS BIGINT) AS big, CAST(1 AS BIT) AS flag,
                CAST(1.5 AS REAL) AS r, CAST(2.25 AS FLOAT) AS f,
                CAST(12345.678 AS DECIMAL(12, 3)) AS d, CAST(1.2345 AS MONEY) AS m,
                N'ñandú' AS t, CAST('6F9619FF-8B86-D011-B42D-00C04FC964FF' AS UNIQUEIDENTIFIER) AS g,
                CAST(0x0102 AS VARBINARY(10)) AS b, CAST('2024-01-02' AS DATE) AS day,
                CAST('03:04:05.123456' AS TIME(6)) AS tm,
                CAST('2024-01-02T03:04:05.123456' AS DATETIME2(6)) AS at,
                CAST('2024-01-02T03:04:05.5+02:00' AS DATETIMEOFFSET(6)) AS ato,
                CAST(NULL AS INT) AS none_int",
        )
        .unwrap();
    let dtype = |name: &str| frame.column(name).unwrap().dtype().clone();
    assert_eq!(dtype("tiny"), DataType::UInt8);
    assert_eq!(dtype("small"), DataType::Int16);
    assert_eq!(dtype("i"), DataType::Int32);
    assert_eq!(dtype("big"), DataType::Int64);
    assert_eq!(dtype("flag"), DataType::Boolean);
    assert_eq!(dtype("r"), DataType::Float32);
    assert_eq!(dtype("f"), DataType::Float64);
    assert_eq!(dtype("d"), DataType::Decimal(38, 3));
    assert_eq!(dtype("m"), DataType::Decimal(38, 4));
    assert_eq!(dtype("t"), DataType::String);
    assert_eq!(dtype("g"), DataType::String);
    assert_eq!(dtype("b"), DataType::Binary);
    assert_eq!(dtype("day"), DataType::Date);
    assert_eq!(dtype("tm"), DataType::Time);
    assert_eq!(
        dtype("at"),
        DataType::Datetime(TimeUnit::Microseconds, None)
    );
    assert_eq!(
        dtype("ato"),
        DataType::Datetime(TimeUnit::Microseconds, Some(TimeZone::UTC))
    );
    assert_eq!(dtype("none_int"), DataType::Int32);
    let row = |name: &str| frame.column(name).unwrap().get(0).unwrap().to_string();
    assert_eq!(row("big"), "9007199254740993");
    assert_eq!(row("d"), "12345.678");
    assert_eq!(row("m"), "1.2345");
    assert_eq!(row("t"), "\"ñandú\"");
    assert_eq!(row("g"), "\"6F9619FF-8B86-D011-B42D-00C04FC964FF\"");
    assert_eq!(row("day"), "2024-01-02");
    assert_eq!(row("tm"), "03:04:05.123456");
    assert_eq!(row("at"), "2024-01-02 03:04:05.123456");
    assert_eq!(row("ato"), "2024-01-02 01:04:05.500 UTC");
    assert_eq!(row("none_int"), "null");
}

#[test]
fn frames_are_written_and_read_back() {
    let Some(mut db) = client() else { return };
    let name = table("sdk_write");
    let frame = df!(
        "id" => [1i64, 2, 3],
        "amount" => [Some(0.5f64), None, Some(2.25)],
        "label" => [Some("a"), None, Some("é")],
        "flag" => [Some(true), Some(false), None],
    )
    .unwrap()
    .lazy()
    .with_columns([
        col("amount").cast(DataType::Decimal(10, 2)).alias("exact"),
        (col("id") * lit(86_400_000_000i64))
            .cast(DataType::Datetime(TimeUnit::Microseconds, None))
            .alias("at"),
        (col("id") * lit(1_000i64))
            .cast(DataType::Datetime(
                TimeUnit::Microseconds,
                Some(TimeZone::UTC),
            ))
            .alias("at_utc"),
        col("id").cast(DataType::Date).alias("day"),
    ])
    .collect()
    .unwrap();
    assert_eq!(db.write(&frame, &name, WritePolicy::Replace).unwrap(), 3);
    let back = db
        .query(&format!("SELECT * FROM dbo.{name} ORDER BY id"))
        .unwrap();
    for column in [
        "id", "amount", "label", "flag", "exact", "at", "at_utc", "day",
    ] {
        assert_eq!(
            back.column(column).unwrap().as_materialized_series(),
            frame.column(column).unwrap().as_materialized_series(),
            "{column}"
        );
    }
    assert!(db.write(&frame, &name, WritePolicy::Fail).is_err());
    assert_eq!(db.write(&frame, &name, WritePolicy::Append).unwrap(), 3);
    let count = db
        .query(&format!("SELECT COUNT(*) AS n FROM dbo.{name}"))
        .unwrap();
    assert_eq!(count.column("n").unwrap().i32().unwrap().get(0), Some(6));

    // A table made outside: narrower types, a key filled by the server, a column left out.
    let other = table("sdk_append");
    db.execute(&format!(
        "CREATE TABLE dbo.{other} (k INT IDENTITY PRIMARY KEY, id SMALLINT, \
         amount DECIMAL(6, 3), label NVARCHAR(10), at DATETIME, note NVARCHAR(20) DEFAULT N'x')"
    ))
    .unwrap();
    let rows = frame.select(["id", "amount", "label", "at"]).unwrap();
    assert_eq!(db.write(&rows, &other, WritePolicy::Append).unwrap(), 3);
    let back = db
        .query(&format!(
            "SELECT id, CAST(amount AS NVARCHAR(20)) AS amount, label, at, note \
             FROM dbo.{other} ORDER BY id"
        ))
        .unwrap();
    assert_eq!(
        back.column("amount").unwrap().str().unwrap().get(0),
        Some("0.500")
    );
    assert_eq!(
        back.column("note").unwrap().str().unwrap().get(2),
        Some("x")
    );
    assert_eq!(
        back.column("at").unwrap().get(1).unwrap().to_string(),
        "1970-01-03 00:00:00"
    );
    let too_big = df!("id" => [100_000i64]).unwrap();
    let error = db
        .write(&too_big, &other, WritePolicy::Append)
        .unwrap_err()
        .to_string();
    assert!(error.contains("out of the column's range"), "{error}");
    db.execute(&format!("DROP TABLE dbo.{name}; DROP TABLE dbo.{other}"))
        .unwrap();
}

#[test]
fn decimals_money_and_xml_are_written() {
    let Some(mut db) = client() else { return };
    let name = table("sdk_exact");
    db.execute(&format!(
        "CREATE TABLE dbo.{name} (id INT, v DECIMAL(10, 2), m MONEY, doc XML, \
         at DATETIMEOFFSET(3), day DATE, tm TIME(3))"
    ))
    .unwrap();
    let v = Int128Chunked::from_iter_options(
        "v".into(),
        [Some(125i128), Some(-1_000_000_001), None].into_iter(),
    )
    .into_series()
    .into_decimal(10, 2)
    .unwrap();
    let frame = DataFrame::new(
        3,
        vec![
            Series::new("id".into(), [1i32, 2, 3]).into_column(),
            v.into_column(),
            Series::new("m".into(), [Some(1.2345f64), None, Some(-2.5)]).into_column(),
            Series::new("doc".into(), [Some("<a>1</a>"), None, Some("<b/>")]).into_column(),
            Series::new("at".into(), [Some(1_704_164_645_500_000i64), None, Some(0)])
                .cast(&DataType::Datetime(
                    TimeUnit::Microseconds,
                    Some(TimeZone::UTC),
                ))
                .unwrap()
                .into_column(),
            Series::new("day".into(), [Some(19_724i32), None, Some(-1)])
                .cast(&DataType::Date)
                .unwrap()
                .into_column(),
            Series::new("tm".into(), [Some(3_723_500_000_000i64), None, Some(0)])
                .cast(&DataType::Time)
                .unwrap()
                .into_column(),
        ],
    )
    .unwrap();
    assert_eq!(db.write(&frame, &name, WritePolicy::Append).unwrap(), 3);
    let back = db
        .query(&format!(
            "SELECT CAST(v AS NVARCHAR(30)) AS v, m, \
             CAST(doc AS NVARCHAR(30)) AS doc, at, day, \
             CONVERT(NVARCHAR(20), tm, 114) AS tm FROM dbo.{name} ORDER BY id"
        ))
        .unwrap();
    let texts = |column: &str| -> Vec<Option<String>> {
        back.column(column)
            .unwrap()
            .str()
            .unwrap()
            .iter()
            .map(|v| v.map(str::to_string))
            .collect()
    };
    assert_eq!(
        texts("v"),
        [Some("1.25".into()), Some("-10000000.01".into()), None]
    );
    let money = back
        .column("m")
        .unwrap()
        .decimal()
        .unwrap()
        .physical()
        .clone();
    assert_eq!(
        money.iter().collect::<Vec<_>>(),
        [Some(12_345), None, Some(-25_000)]
    );
    assert_eq!(texts("doc")[0].as_deref(), Some("<a>1</a>"));
    assert_eq!(
        back.column("at").unwrap().get(0).unwrap().to_string(),
        "2024-01-02 03:04:05.500 UTC"
    );
    assert_eq!(
        back.column("day").unwrap().get(2).unwrap().to_string(),
        "1969-12-31"
    );
    assert!(texts("tm")[0].as_deref().unwrap().starts_with("01:02:03.5"));
    db.execute(&format!("DROP TABLE dbo.{name}")).unwrap();
}

#[test]
fn a_failed_write_leaves_the_table_as_it_was() {
    let Some(mut db) = client() else { return };
    let name = table("sdk_atomic");
    let first = df!("id" => [1i64, 2]).unwrap();
    db.write(&first, &name, WritePolicy::Replace).unwrap();
    // The new frame's second value does not fit the column the statements make.
    let wider = df!("id" => [3i64, 4_000_000_000]).unwrap();
    let statements = vec![
        format!("DELETE FROM dbo.{name}"),
        format!("ALTER TABLE dbo.{name} ALTER COLUMN id INT"),
    ];
    let error = db
        .write_after(&statements, &wider, &name)
        .unwrap_err()
        .to_string();
    assert!(error.contains("out of the column's range"), "{error}");
    let kept = db
        .query(&format!("SELECT id FROM dbo.{name} ORDER BY id"))
        .unwrap();
    assert_eq!(kept.column("id").unwrap().dtype(), &DataType::Int64);
    assert_eq!(kept.height(), 2);
    assert_eq!(
        db.write_after(
            &[format!("DELETE FROM dbo.{name}")],
            &first.head(Some(1)),
            &name
        )
        .unwrap(),
        1
    );
    db.execute(&format!("DROP TABLE dbo.{name}")).unwrap();
}

#[test]
fn columns_with_long_names_are_written() {
    // Babelfish keeps PostgreSQL's 63-byte names: a longer column name is stored as a
    // prefix and an MD5 of the name, and a write failed with "Table ... has no column"
    // (L-241). SQL Server keeps 128 characters.
    let Some(mut db) = client() else { return };
    let name = table("sdk_long");
    let long = "Customer_Lifetime_Value_After_Discounts_And_Refunds_In_Local_Currency";
    let accented = "é".repeat(40);
    let frame = df!(
        "id" => [1i64, 2],
        long => [1.5f64, 2.5],
        accented.as_str() => ["a", "b"],
    )
    .unwrap();
    for policy in [
        WritePolicy::Replace,
        WritePolicy::Replace,
        WritePolicy::Append,
    ] {
        assert_eq!(db.write(&frame, &name, policy).unwrap(), 2);
    }
    let back = db
        .query(&format!(
            "SELECT COUNT(*) AS n, SUM([{long}]) AS total, MIN([{accented}]) AS first \
             FROM dbo.{name}"
        ))
        .unwrap();
    assert_eq!(back.column("n").unwrap().i32().unwrap().get(0), Some(4));
    assert_eq!(
        back.column("total").unwrap().f64().unwrap().get(0),
        Some(8.0)
    );
    assert_eq!(
        back.column("first").unwrap().str().unwrap().get(0),
        Some("a")
    );
    db.execute(&format!("DROP TABLE dbo.{name}")).unwrap();
}
