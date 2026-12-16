use deltalake::arrow::util::display::array_value_to_string;
use deltalake::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use mage_singer::destination::{Destination, Options, Output};

use super::*;

#[derive(Default)]
struct Collected {
    states: Vec<PyValue>,
}

impl Output for Collected {
    fn log(&mut self, _level: &str, _message: &str, _tags: PyValue) {}

    fn state(&mut self, state: &PyValue) -> Result<(), SingerError> {
        self.states.push(state.clone());
        Ok(())
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// A SCHEMA line; `properties` is JSON text, as its order is the columns' order (json!
/// sorts keys).
fn schema_line(properties: &str, extra: &serde_json::Value) -> String {
    let properties = properties.replace('\n', " ");
    let mut extra = extra.to_string();
    extra.remove(0);
    let comma = if extra.len() > 1 { ", " } else { "" };
    format!(
        r#"{{"type": "SCHEMA", "stream": "s", "schema": {{"properties": {properties}}}{comma}{extra}"#
    )
}

fn record(values: &serde_json::Value) -> String {
    serde_json::json!({"type": "RECORD", "stream": "s", "record": values}).to_string()
}

/// Runs the destination over `lines` into the table in `dir`.
fn run_with(
    rt: &tokio::runtime::Runtime,
    dir: &std::path::Path,
    config: &serde_json::Value,
    lines: &[String],
    adjust: impl FnOnce(&mut SingerDelta),
) -> Result<(), SingerError> {
    let config = PyValue::parse(&config.to_string()).unwrap();
    let mut writer = SingerDelta::new(
        rt.handle().clone(),
        Place::folder(&dir.join("table")).unwrap(),
        &config,
    );
    adjust(&mut writer);
    let mut options = Options::from_config(&config, None);
    options.now = || "2026-12-03 00:00:00.000000".into();
    let mut output = Collected::default();
    let input = format!("{}\n", lines.join("\n"));
    Destination::new(options, &mut writer, &mut output).run(input.as_bytes())
}

fn run(
    rt: &tokio::runtime::Runtime,
    dir: &std::path::Path,
    config: &serde_json::Value,
    lines: &[String],
) -> Result<(), SingerError> {
    run_with(rt, dir, config, lines, |_| {})
}

/// The table's columns (name and type) and its rows (sorted), without the run's times.
fn read(rt: &tokio::runtime::Runtime, dir: &std::path::Path) -> (Vec<String>, Vec<String>) {
    let path = dir.join("table");
    rt.block_on(async {
        let place = Place::folder(&path).unwrap();
        let table = DeltaTable::try_from_url_with_storage_options(place.uri, HashMap::new())
            .await
            .unwrap();
        let snapshot = table.snapshot().unwrap();
        let schema: Schema = (&snapshot.metadata().parse_schema().unwrap())
            .try_into_arrow()
            .unwrap();
        let columns: Vec<String> = schema
            .fields()
            .iter()
            .filter(|f| !f.name().starts_with("_mage_"))
            .map(|f| format!("{}:{}", f.name(), f.data_type()))
            .collect();
        let mut rows = Vec::new();
        for file in snapshot.log_data().iter() {
            let partitions = file.partition_values_map();
            let reader = ParquetRecordBatchReaderBuilder::try_new(
                std::fs::File::open(path.join(file.path().as_ref())).unwrap(),
            )
            .unwrap()
            .build()
            .unwrap();
            for batch in reader {
                let batch = batch.unwrap();
                for row in 0..batch.num_rows() {
                    let values: Vec<String> = schema
                        .fields()
                        .iter()
                        .filter(|f| !f.name().starts_with("_mage_"))
                        .map(|f| match batch.column_by_name(f.name()) {
                            Some(c) if c.is_null(row) => "null".to_string(),
                            Some(c) => array_value_to_string(c, row).unwrap(),
                            None => match partitions.get(f.name()) {
                                Some(Some(v)) => v.clone(),
                                _ => "null".to_string(),
                            },
                        })
                        .collect();
                    rows.push(values.join("|"));
                }
            }
        }
        rows.sort();
        (columns, rows)
    })
}

#[test]
fn columns_take_the_schema_types_and_values_convert_as_pyarrow_converts_them() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let lines = vec![
        schema_line(
            r#"{"id": {"type": ["integer"]}, "k": {"type": ["null", "string"]},
                "n": {"type": ["null", "number"]}, "b": {"type": ["null", "boolean"]},
                "o": {"type": ["null", "object"]},
                "text": {"anyOf": [{"type": ["null"]}, {"type": ["string"]}]},
                "one": {"type": "integer"}}"#,
            &serde_json::json!({"disable_column_type_check": true}),
        ),
        record(&serde_json::json!({
            "id": 1, "k": 2, "n": 3, "b": true, "o": {"a": [1, null]}, "text": 1.5, "one": 7,
        })),
        record(&serde_json::json!({
            "id": 2.0, "k": true, "n": true, "o": [1], "text": 1e20, "extra": "not in it",
        })),
    ];
    run(&rt, dir.path(), &serde_json::json!({}), &lines).unwrap();
    let (columns, rows) = read(&rt, dir.path());
    assert_eq!(
        columns,
        [
            "id:Int64",
            "k:Utf8",
            "n:Float64",
            "b:Boolean",
            "o:Utf8",
            "text:Utf8",
            // I-685: a type given as one string.
            "one:Int64",
        ]
    );
    assert_eq!(
        rows,
        [
            "1|2|3.0|true|{\"a\": [1, null]}|1.5|7",
            "2|True|1.0|null|[1]|1e+20|null",
        ]
    );
}

#[test]
fn a_float_with_a_fraction_in_an_integer_column_fails() {
    // I-683: pyarrow wrote 2.5 as 2.
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let lines = vec![
        schema_line(
            r#"{"id": {"type": ["integer"]}}"#,
            &serde_json::json!({"disable_column_type_check": true}),
        ),
        record(&serde_json::json!({"id": 2.5})),
    ];
    let error = run(&rt, dir.path(), &serde_json::json!({}), &lines).unwrap_err();
    assert_eq!(
        error.to_string(),
        "Column id is an integer column; 2.5 is not an integer."
    );
}

#[test]
fn the_error_named_is_the_first_column_with_a_bad_value_as_in_python() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let lines = vec![
        schema_line(
            r#"{"a": {"type": ["integer"]}, "b": {"type": ["boolean"]}}"#,
            &serde_json::json!({"disable_column_type_check": true}),
        ),
        record(&serde_json::json!({"a": 1, "b": 1})),
        record(&serde_json::json!({"a": true, "b": true})),
    ];
    let error = run(&rt, dir.path(), &serde_json::json!({}), &lines).unwrap_err();
    assert_eq!(error.to_string(), "Column a: expected integer, got bool.");
}

#[test]
fn an_append_adds_new_columns_after_the_tables_own() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let first = vec![
        schema_line(
            r#"{"id": {"type": ["integer"]}, "k": {"type": ["string"]}}"#,
            &serde_json::json!({}),
        ),
        record(&serde_json::json!({"id": 1, "k": "a"})),
    ];
    run(&rt, dir.path(), &serde_json::json!({}), &first).unwrap();
    let second = vec![
        schema_line(
            r#"{"n": {"type": ["number"]}, "id": {"type": ["integer"]}}"#,
            &serde_json::json!({}),
        ),
        record(&serde_json::json!({"id": 2, "n": 1.5})),
    ];
    run(&rt, dir.path(), &serde_json::json!({}), &second).unwrap();
    let (columns, rows) = read(&rt, dir.path());
    assert_eq!(columns, ["id:Int64", "k:Utf8", "n:Float64"]);
    assert_eq!(rows, ["1|a|null", "2|null|1.5"]);
}

#[test]
fn on_a_partitioned_table_new_columns_come_after_the_partition_columns() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let properties =
        r#"{"a": {"type": ["integer"]}, "k": {"type": ["string"]}, "b": {"type": ["integer"]}}"#;
    let first = vec![
        schema_line(properties, &serde_json::json!({"partition_keys": ["k"]})),
        record(&serde_json::json!({"a": 1, "k": "x", "b": 2})),
    ];
    run(&rt, dir.path(), &serde_json::json!({}), &first).unwrap();
    assert_eq!(read(&rt, dir.path()).0, ["a:Int64", "k:Utf8", "b:Int64"]);
    let second = vec![
        schema_line(
            r#"{"x": {"type": ["integer"]}, "a": {"type": ["integer"]},
                "k": {"type": ["string"]}, "b": {"type": ["integer"]}}"#,
            &serde_json::json!({"partition_keys": ["k"]}),
        ),
        record(&serde_json::json!({"x": 9, "a": 3, "k": "y", "b": 4})),
    ];
    run(&rt, dir.path(), &serde_json::json!({}), &second).unwrap();
    let (columns, rows) = read(&rt, dir.path());
    assert_eq!(columns, ["a:Int64", "b:Int64", "k:Utf8", "x:Int64"]);
    assert_eq!(rows, ["1|2|x|null", "3|4|y|9"]);
}

#[test]
fn values_are_cast_to_the_tables_types_and_a_double_into_a_long_is_refused() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let integer = vec![
        schema_line(r#"{"id": {"type": ["integer"]}}"#, &serde_json::json!({})),
        record(&serde_json::json!({"id": 1})),
    ];
    run(&rt, dir.path(), &serde_json::json!({}), &integer).unwrap();
    let text = |value: &str| {
        vec![
            schema_line(r#"{"id": {"type": ["string"]}}"#, &serde_json::json!({})),
            record(&serde_json::json!({"id": value})),
        ]
    };
    run(&rt, dir.path(), &serde_json::json!({}), &text("4")).unwrap();
    let error = run(&rt, dir.path(), &serde_json::json!({}), &text("4x")).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Cannot cast string '4x' to value of Int64 type"),
        "{error}"
    );
    let number = vec![
        schema_line(r#"{"id": {"type": ["number"]}}"#, &serde_json::json!({})),
        record(&serde_json::json!({"id": 5.0})),
    ];
    let error = run(&rt, dir.path(), &serde_json::json!({}), &number).unwrap_err();
    assert_eq!(
        error.to_string(),
        "Schema error: Cannot merge field id from Float64 to Int64"
    );
    assert_eq!(read(&rt, dir.path()).1, ["1", "4"]);
}

/// Overwrite mode with about one record per batch.
fn small_batches() -> serde_json::Value {
    serde_json::json!({"mode": "overwrite", "maximum_batch_size_mb": 0.00001})
}

#[test]
fn overwrite_replaces_the_table_once_per_sync() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let schema = schema_line(
        r#"{"id": {"type": ["integer"]}, "k": {"type": ["string"]}}"#,
        &serde_json::json!({}),
    );
    let first = vec![
        schema.clone(),
        record(&serde_json::json!({"id": 1, "k": "a"})),
    ];
    run(&rt, dir.path(), &serde_json::json!({}), &first).unwrap();
    let second = vec![
        schema,
        record(&serde_json::json!({"id": 2, "k": "a"})),
        record(&serde_json::json!({"id": 3, "k": "b"})),
    ];
    run(&rt, dir.path(), &small_batches(), &second).unwrap();
    assert_eq!(read(&rt, dir.path()).1, ["2|a", "3|b"]);
}

#[test]
fn overwrite_replaces_each_partition_once_per_sync() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let schema = schema_line(
        r#"{"id": {"type": ["integer"]}, "k": {"type": ["string"]}}"#,
        &serde_json::json!({"partition_keys": ["k"]}),
    );
    let first = vec![
        schema.clone(),
        record(&serde_json::json!({"id": 1, "k": "a"})),
        record(&serde_json::json!({"id": 2, "k": "b"})),
    ];
    run(&rt, dir.path(), &serde_json::json!({}), &first).unwrap();
    let second = vec![
        schema,
        record(&serde_json::json!({"id": 3, "k": "a"})),
        record(&serde_json::json!({"id": 4, "k": "a"})),
        record(&serde_json::json!({"id": 5, "k": "c"})),
    ];
    run(&rt, dir.path(), &small_batches(), &second).unwrap();
    assert_eq!(read(&rt, dir.path()).1, ["2|b", "3|a", "4|a", "5|c"]);
}

#[test]
fn a_batch_written_before_a_failure_that_hid_it_is_not_written_again() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let lines = vec![
        schema_line(r#"{"id": {"type": ["integer"]}}"#, &serde_json::json!({})),
        record(&serde_json::json!({"id": 1})),
    ];
    run_with(&rt, dir.path(), &serde_json::json!({}), &lines, |w| {
        w.run = 7_000_000;
    })
    .unwrap();
    // The same run's batch again, as a retry after its commit landed.
    run_with(&rt, dir.path(), &serde_json::json!({}), &lines, |w| {
        w.run = 7_000_000;
    })
    .unwrap();
    assert_eq!(read(&rt, dir.path()).1, ["1"]);
    // Another run writes it.
    run(&rt, dir.path(), &serde_json::json!({}), &lines).unwrap();
    assert_eq!(read(&rt, dir.path()).1, ["1", "1"]);
}

#[test]
fn a_location_without_a_delta_log_is_cleared_first_on_s3() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    let table = dir.path().join("table");
    std::fs::create_dir_all(table.join("old")).unwrap();
    std::fs::write(table.join("old/part-0.parquet"), b"left by a failed write").unwrap();
    let lines = vec![
        schema_line(r#"{"id": {"type": ["integer"]}}"#, &serde_json::json!({})),
        record(&serde_json::json!({"id": 1})),
    ];
    run_with(&rt, dir.path(), &serde_json::json!({}), &lines, |w| {
        w.place.clears_without_log = true;
    })
    .unwrap();
    assert!(!table.join("old/part-0.parquet").exists());
    // With a log, nothing is removed.
    std::fs::write(table.join("note.txt"), b"kept").unwrap();
    run_with(&rt, dir.path(), &serde_json::json!({}), &lines, |w| {
        w.place.clears_without_log = true;
    })
    .unwrap();
    assert!(table.join("note.txt").exists());
    assert_eq!(read(&rt, dir.path()).1, ["1", "1"]);
}

#[test]
fn the_s3_and_azure_configs_name_the_table_and_its_options_as_python_does() {
    let s3 = Place::s3(
        &PyValue::parse(
            r#"{"bucket": "lake", "object_key_path": "raw/sales", "table": "orders",
                "aws_access_key_id": "k", "aws_secret_access_key": "s",
                "aws_endpoint": "http://minio:9000"}"#,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(s3.uri.as_str(), "s3://lake/raw/sales/orders/");
    assert_eq!(s3.storage["AWS_REGION"], "us-west-2");
    assert_eq!(s3.storage["AWS_ALLOW_HTTP"], "true");
    assert_eq!(s3.storage["AWS_S3_ALLOW_UNSAFE_RENAME"], "true");
    assert!(s3.clears_without_log);
    let error = Place::s3(&PyValue::parse(r#"{"bucket": "lake"}"#).unwrap()).unwrap_err();
    assert_eq!(
        error.to_string(),
        "The Delta Lake S3 destination needs object_key_path in its config."
    );
    let azure = Place::azure(
        &PyValue::parse(
            r#"{"table_uri": "abfss://c@acct.dfs.core.windows.net/sales/orders",
                "account_name": "acct", "access_key": "secret"}"#,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        azure.uri.as_str(),
        "abfss://c@acct.dfs.core.windows.net/sales/orders/"
    );
    assert_eq!(azure.storage["azure_storage_account_name"], "acct");
    assert!(!azure.clears_without_log);
    // The documented form, without the account in it (I-686 in Python).
    let short = Place::azure(
        &PyValue::parse(
            r#"{"table_uri": "abfs://c/sales/orders", "account_name": "acct",
                "access_key": "secret"}"#,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(short.uri.as_str(), "abfs://c/sales/orders/");
}

#[test]
fn posix_join_follows_python() {
    assert_eq!(posix_join(&["s3://b", "a", "t"]), "s3://b/a/t");
    assert_eq!(posix_join(&["s3://b", "a/", "t"]), "s3://b/a/t");
    assert_eq!(posix_join(&["s3://b", "/a", "t"]), "/a/t");
    assert_eq!(posix_join(&["s3://b", "", "t"]), "s3://b/t");
}

/// A table made beforehand with a decimal column, as for money.
fn decimal_table(rt: &tokio::runtime::Runtime, dir: &std::path::Path) {
    rt.block_on(async {
        let place = Place::folder(&dir.join("table")).unwrap();
        let table = DeltaTable::try_from_url_with_storage_options(place.uri, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::new(vec![
            Field::new("id", ArrowType::Int64, true),
            Field::new("price", ArrowType::Decimal128(18, 2), true),
        ]);
        let kernel: StructType = (&schema).try_into_kernel().unwrap();
        table
            .create()
            .with_columns(kernel.fields().cloned())
            .await
            .unwrap();
    });
}

fn price_lines(prices: &[&str]) -> Vec<String> {
    let mut lines = vec![schema_line(
        r#"{"id": {"type": ["integer"]}, "price": {"type": ["null", "number"]}}"#,
        &serde_json::json!({}),
    )];
    // Written as text: serde_json would read each price through a float.
    lines.extend(prices.iter().enumerate().map(|(i, price)| {
        format!(r#"{{"type": "RECORD", "stream": "s", "record": {{"id": {i}, "price": {price}}}}}"#)
    }));
    lines
}

#[test]
fn numbers_keep_every_digit_into_a_decimal_column() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    decimal_table(&rt, dir.path());
    let prices = [
        "1234567890123456.78",
        "9999999999999999.99",
        "-0.07",
        "0.075",
        "-1.005",
        "1.5e3",
        "12",
        "null",
    ];
    run(
        &rt,
        dir.path(),
        &serde_json::json!({}),
        &price_lines(&prices),
    )
    .unwrap();
    let (columns, rows) = read(&rt, dir.path());
    assert_eq!(columns, ["id:Int64", "price:Decimal128(18, 2)"]);
    assert_eq!(
        rows,
        [
            "0|1234567890123456.78",
            "1|9999999999999999.99",
            "2|-0.07",
            "3|0.08",
            "4|-1.01",
            "5|1500.00",
            "6|12.00",
            "7|null",
        ]
    );
}

#[test]
fn a_number_too_large_for_the_decimal_column_fails_the_batch() {
    let (rt, dir) = (runtime(), tempfile::tempdir().unwrap());
    decimal_table(&rt, dir.path());
    let error = run(
        &rt,
        dir.path(),
        &serde_json::json!({}),
        &price_lines(&["1.5", "12345678901234567.5"]),
    )
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Column price: 12345678901234567.5 does not fit the table's decimal(18, 2)."
    );
    assert!(read(&rt, dir.path()).1.is_empty());
}

#[test]
fn scaled_rounds_half_away_from_zero_and_checks_the_precision() {
    let cases: [(&str, u8, i8, Option<i128>); 12] = [
        ("123.45", 10, 2, Some(12345)),
        ("1.005", 10, 2, Some(101)),
        ("-1.005", 10, 2, Some(-101)),
        ("1.004999", 10, 2, Some(100)),
        ("1.5e2", 10, 0, Some(150)),
        ("1E-7", 10, 2, Some(0)),
        ("0.005", 10, 2, Some(1)),
        ("-0", 5, 2, Some(0)),
        ("999.995", 5, 2, None),
        ("999.994", 5, 2, Some(99999)),
        ("1e400", 38, 2, None),
        ("1e-400", 38, 2, Some(0)),
    ];
    for (text, precision, scale, wanted) in cases {
        assert_eq!(scaled(text, precision, scale), wanted, "{text}");
    }
    assert_eq!(
        scaled("99999999999999999999999999999999999999", 38, 0),
        Some(99_999_999_999_999_999_999_999_999_999_999_999_999)
    );
    for bad in ["", "-", "1.2.3", "abc", "1e", "e5", "."] {
        assert_eq!(scaled(bad, 10, 2), None, "{bad}");
    }
}
