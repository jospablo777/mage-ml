use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType, UInt64Type};
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;
use std::fmt::Write as _;

use super::*;

fn golden(name: &str) -> Value {
    let text = match name {
        "iso" => include_str!("../../tests/golden/iso_datetimes.json"),
        _ => include_str!("../../tests/golden/object_batches.json"),
    };
    serde_json::from_str(text).unwrap()
}

#[test]
fn iso_text_is_read_as_pandas_reads_it() {
    for case in golden("iso").as_array().unwrap() {
        let text = case["text"].as_str().unwrap();
        match mage_singer::iso::parse(text) {
            Ok(None) => assert_eq!(case["null"], true, "{text:?}: null"),
            Ok(Some(p)) => {
                assert!(case.get("error").is_none(), "{text:?}: pandas refuses it");
                assert_eq!(
                    p.floor_micros(),
                    case["micros"].as_i64().unwrap(),
                    "{text:?}"
                );
                assert_eq!(
                    p.offset_seconds.map(i64::from),
                    case["offset"].as_i64(),
                    "{text:?}: offset"
                );
                let unit = if p.nanosecond_unit { "ns" } else { "us" };
                assert_eq!(unit, case["unit"].as_str().unwrap(), "{text:?}: unit");
            }
            Err(_) => assert!(case.get("error").is_some(), "{text:?}: pandas reads it"),
        }
    }
}

/// pyarrow's name of an Arrow type.
fn pyarrow_name(t: &DataType) -> String {
    match t {
        DataType::Int64 => "int64".into(),
        DataType::UInt64 => "uint64".into(),
        DataType::Float64 => "double".into(),
        DataType::Boolean => "bool".into(),
        DataType::Utf8 => "string".into(),
        DataType::LargeUtf8 => "large_string".into(),
        DataType::Null => "null".into(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => "timestamp[us]".into(),
        DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) => format!("timestamp[us, tz={tz}]"),
        DataType::List(f) => format!("list<{}: {}>", f.name(), pyarrow_name(f.data_type())),
        DataType::Struct(fields) => format!(
            "struct<{}>",
            fields
                .iter()
                .map(|f| format!("{}: {}", f.name(), pyarrow_name(f.data_type())))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        other => format!("{other:?}"),
    }
}

/// `datetime.isoformat()` of microseconds since 1970.
fn isoformat(micros: i64, utc: bool) -> String {
    let seconds = micros.div_euclid(1_000_000);
    let fraction = micros.rem_euclid(1_000_000);
    let time = chrono::DateTime::from_timestamp(seconds, 0)
        .unwrap()
        .naive_utc();
    let mut out = time.format("%Y-%m-%dT%H:%M:%S").to_string();
    if fraction != 0 {
        let _ = write!(out, ".{fraction:06}");
    }
    if utc {
        out.push_str("+00:00");
    }
    out
}

/// A value as the golden's `plain()` writes pyarrow's `to_pylist()` of it.
fn plain(array: &ArrayRef, row: usize) -> Value {
    if array.is_null(row) {
        return Value::Null;
    }
    match array.data_type() {
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).into(),
        DataType::UInt64 => array.as_primitive::<UInt64Type>().value(row).into(),
        DataType::Float64 => {
            let f = array.as_primitive::<Float64Type>().value(row);
            if f.is_nan() { "NaN".into() } else { f.into() }
        }
        DataType::Boolean => array.as_boolean().value(row).into(),
        DataType::Utf8 => array.as_string::<i32>().value(row).into(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).into(),
        DataType::Null => Value::Null,
        DataType::Timestamp(_, tz) => isoformat(
            array.as_primitive::<TimestampMicrosecondType>().value(row),
            tz.is_some(),
        )
        .into(),
        DataType::List(_) => {
            let items = array.as_list::<i32>().value(row);
            Value::Array((0..items.len()).map(|i| plain(&items, i)).collect())
        }
        DataType::Struct(fields) => {
            let s = array.as_struct();
            Value::Object(
                fields
                    .iter()
                    .zip(s.columns())
                    .map(|(f, c)| (f.name().clone(), plain(c, row)))
                    .collect(),
            )
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn batches_are_the_files_the_python_programs_write() {
    let (mut compared, mut failing, mut json_compared) = (0, 0, 0);
    for case in golden("batches").as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let records: Vec<PyValue> = case["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| PyValue::parse(r.as_str().unwrap()).unwrap())
            .collect();
        let rows = records.len();
        let properties = match &case["properties"] {
            Value::Null => None,
            p => Some(PyValue::parse(&p.to_string()).unwrap()),
        };
        let mut columns = mage_singer::pandas::columns(records, properties.as_ref());
        let converted = if case["s3_dates"] == true {
            mage_singer::pandas::s3_conversions(
                &mut columns,
                properties.as_ref(),
                case["header_format"].as_str(),
            )
        } else {
            Ok(())
        };
        if let Some(want) = case["to_json"].as_str() {
            // --load_sample_data: the frame before S3's conversions.
            let records: Vec<PyValue> = case["records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| PyValue::parse(r.as_str().unwrap()).unwrap())
                .collect();
            let plain = mage_singer::pandas::columns(records, properties.as_ref());
            assert_eq!(
                mage_singer::pandas::to_json(&plain, rows),
                want,
                "{name}: to_json"
            );
            json_compared += 1;
        }
        if case.get("error").is_some() {
            assert!(converted.is_err(), "{name}: Python fails");
            failing += 1;
            continue;
        }
        compared += 1;
        converted.unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(
            mage_singer::pandas::csv(&columns, rows),
            case["csv"].as_str().unwrap(),
            "{name}: CSV"
        );
        let bytes = parquet_bytes(&columns, rows).unwrap_or_else(|e| panic!("{name}: {e}"));
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let mut pandas: Value =
            serde_json::from_str(&reader.schema().metadata()["pandas"]).unwrap();
        let mut want = case["pandas"].clone();
        for meta in [&mut pandas, &mut want] {
            let object = meta.as_object_mut().unwrap();
            object.remove("creator");
            object.remove("pandas_version");
        }
        assert_eq!(pandas, want, "{name}: pandas metadata");
        let batches: Vec<_> = reader.build().unwrap().map(Result::unwrap).collect();
        let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
        let wanted = case["parquet"].as_array().unwrap();
        assert_eq!(batch.num_columns(), wanted.len(), "{name}: columns");
        for (i, want) in wanted.iter().enumerate() {
            let field = batch.schema().field(i).clone();
            assert_eq!(field.name(), want["name"].as_str().unwrap(), "{name}");
            assert_eq!(
                pyarrow_name(field.data_type()),
                want["type"].as_str().unwrap(),
                "{name}: {} type",
                field.name()
            );
            let column = batch.column(i);
            let values: Vec<Value> = (0..column.len()).map(|r| plain(column, r)).collect();
            assert_eq!(
                Value::Array(values),
                want["values"],
                "{name}: {} values",
                field.name()
            );
        }
    }
    assert_eq!((compared, failing), (69, 2));
    assert!(json_compared > 50, "{json_compared}");
}

#[test]
fn settings_name_the_objects_as_python_does() {
    let config = PyValue::parse(
        r#"{"bucket": "lake", "object_key_path": "raw/sales", "table": "orders",
            "file_type": "parquet", "date_partition_format": "%Y/%m/%d"}"#,
    )
    .unwrap();
    let settings = Settings::new(Program::AmazonS3, &config).unwrap();
    assert_eq!(settings.prefix, "raw/sales/orders");
    let gcs = Settings::new(
        Program::GoogleCloudStorage,
        &PyValue::parse(r#"{"bucket": "lake", "table": "orders", "file_type": "csv"}"#).unwrap(),
    )
    .unwrap();
    assert_eq!(gcs.prefix, "orders");
    let error = Settings::new(
        Program::AmazonS3,
        &PyValue::parse(
            r#"{"bucket": "b", "object_key_path": "p", "table": "t", "file_type": "json"}"#,
        )
        .unwrap(),
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "File type json is not supported.");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let objects = SingerObjects::connect(
        rt.handle().clone(),
        Program::AmazonS3,
        &PyValue::parse(
            r#"{"bucket": "lake", "object_key_path": "raw", "table": "t", "file_type": "csv",
                "date_partition_format": "%Y/%m/%d", "aws_access_key_id": "k",
                "aws_secret_access_key": "s"}"#,
        )
        .unwrap(),
    )
    .unwrap();
    let time = chrono::DateTime::from_timestamp(1_796_300_000, 123_456_000).unwrap();
    let key = objects.key(&time).unwrap();
    assert!(
        key.starts_with("raw/t/2026/12/03/20261203-")
            && std::path::Path::new(&key).extension() == Some("csv".as_ref()),
        "{key}"
    );
    assert_eq!(
        key.len(),
        "raw/t/2026/12/03/20261203-125320-123456-01234567.csv".len()
    );
    assert_ne!(
        objects.key(&time).unwrap(),
        key,
        "names differ within a second"
    );
    assert_eq!(posix_join(&["", "t", "f"]), "t/f");
    assert_eq!(posix_join(&["a/", "t"]), "a/t");
}
