use std::sync::Arc;

use arrow_array::{
    ArrayRef, Date32Array, Decimal128Array, DurationNanosecondArray, Int32Array, StringArray,
    Time32SecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use mage_singer::PyValue;

use super::csv::{self, Kind};
use super::values::{self, timedelta_isoformat, timedelta_text};
use super::{gcs_stream_id, s3_stream_id};

fn kinds(body: &str) -> Vec<Kind> {
    csv::header(&format!("a\n{body}")).unwrap().kinds
}

fn rows(text: &str) -> Vec<Vec<PyValue>> {
    let header = csv::header(text).unwrap();
    let mut out = Vec::new();
    csv::for_each_row(text, &header, |row| {
        out.push(row.to_vec());
        Ok(())
    })
    .unwrap();
    out
}

fn s(text: &str) -> PyValue {
    PyValue::Str(text.into())
}

fn i(digits: &str) -> PyValue {
    PyValue::Int(digits.into())
}

#[test]
fn values_are_typed_as_polars_typed_them() {
    // What pl.read_csv(infer_schema_length=None) gave for a column of each.
    for (body, kind) in [
        ("1\n-2\n007\n\"3\"\n", Kind::Integer),
        ("1\n+3\n", Kind::Text),
        ("1.5\n2\n", Kind::Float),
        (
            "1e3\n.5\n5.\ninf\nNaN\n-inf\n+1.5\n1E-2\n-.5\n1.5e+3\n+inf\n-NaN\n",
            Kind::Float,
        ),
        ("Inf\n", Kind::Text),
        ("nan\n", Kind::Text),
        ("1.e3\n", Kind::Text),
        ("infinity\n", Kind::Text),
        ("true\nFALSE\ntRuE\n\"True\"\n", Kind::Boolean),
        (" true\n", Kind::Text),
        ("true\n1\n", Kind::Text),
        ("\n\n", Kind::Null),
        ("\"\"\n1\n", Kind::Text),
        (" 1\n", Kind::Text),
        ("0x10\n", Kind::Text),
        ("1_000\n", Kind::Text),
        ("9223372036854775808\n", Kind::Integer),
        ("2024-01-01\n", Kind::Text),
    ] {
        assert_eq!(kinds(body), vec![kind], "{body:?}");
    }
}

#[test]
fn rows_split_as_polars_split_them() {
    assert_eq!(
        rows("a,b\n\"x,y\",\"l1\nl2\"\n\"q\"\"q\",\n"),
        vec![vec![s("x,y"), s("l1\nl2")], vec![s("q\"q"), PyValue::Null]]
    );
    // A blank line is a row of nulls; a short row ends in nulls; CRLF line ends.
    assert_eq!(
        rows("a,b\r\n1,2\r\n\r\n3\r\n"),
        vec![
            vec![i("1"), i("2")],
            vec![PyValue::Null, PyValue::Null],
            vec![i("3"), PyValue::Null],
        ]
    );
    // No line end after the last row.
    assert_eq!(rows("a\n1"), vec![vec![i("1")]]);
    // Repeated and empty names.
    let header = csv::header("a,a,,a,\n").unwrap();
    assert_eq!(
        header.names,
        ["a", "a_duplicated_0", "", "a_duplicated_1", "_duplicated_0"]
    );
    assert_eq!(header.kinds, vec![Kind::Null; 5]);
    assert!(
        csv::header("a\n1,2\n")
            .unwrap_err()
            .contains("more than the header")
    );
    assert_eq!(csv::header("").unwrap_err(), "empty CSV");
}

#[test]
fn values_are_converted_as_polars_converted_them() {
    fn field(text: &str, quoted: bool) -> csv::Field<'_> {
        csv::Field {
            text: text.into(),
            quoted,
        }
    }
    assert_eq!(csv::value(Kind::Integer, &field("-007", false)), i("-7"));
    assert_eq!(csv::value(Kind::Integer, &field("-0", false)), i("0"));
    assert_eq!(
        csv::value(
            Kind::Integer,
            &field("170141183460469231731687303715884105728", false)
        ),
        i("170141183460469231731687303715884105728")
    );
    assert_eq!(
        csv::value(Kind::Float, &field("2", false)),
        PyValue::Float(2.0)
    );
    assert_eq!(
        csv::value(Kind::Float, &field("1.7976931348623157e309", false)).simplejson(),
        "null"
    );
    assert_eq!(
        csv::value(Kind::Float, &field("-NaN", false)).simplejson(),
        "null"
    );
    assert_eq!(
        csv::value(Kind::Boolean, &field("TRUE", true)),
        PyValue::Bool(true)
    );
    assert_eq!(csv::value(Kind::Text, &field("", true)), s(""));
    assert_eq!(csv::value(Kind::Text, &field("", false)), PyValue::Null);
}

#[test]
fn text_that_is_not_utf8_is_decoded() {
    assert_eq!(csv::decoded(b"\xef\xbb\xbfa\n1\n"), "a\n1\n");
    assert_eq!(csv::decoded("a\ncafé\n".as_bytes()), "a\ncafé\n");
    assert_eq!(
        csv::decoded(b"a\ncaf\xe9 cr\xe8me br\xfbl\xe9e\n"),
        "a\ncafé crème brûlée\n"
    );
}

#[test]
fn text_is_read_a_chunk_at_a_time() {
    // A character cut by the end of the first chunk (1 << 18 bytes) is still UTF-8.
    let mut text = String::from("a\n");
    text.push_str(&"x".repeat((1 << 18) - text.len() - 1));
    text.push_str("é\n");
    assert_eq!(csv::decoded(text.as_bytes()), text);
    // Latin-1 longer than a chunk is decoded whole, its characters kept across chunks.
    let latin: Vec<u8> = b"a\n"
        .iter()
        .copied()
        .chain(b"caf\xe9\n".repeat(100_000))
        .collect();
    let decoded = csv::decoded(&latin);
    assert_eq!(decoded.len(), 2 + "café\n".len() * 100_000);
    assert!(decoded.ends_with("café\ncafé\n"));
    assert_eq!(csv::decoded(b""), "");
}

#[test]
fn decimals_print_as_python_prints_them() {
    use mage_singer::pyvalue::decimal_string;
    assert_eq!(decimal_string(false, "150", -2), "1.50");
    assert_eq!(decimal_string(true, "1", -2), "-0.01");
    assert_eq!(decimal_string(false, "100", -9), "1.00E-7");
    assert_eq!(decimal_string(false, "0", -9), "0E-9");
    assert_eq!(decimal_string(false, "0", -2), "0.00");
    assert_eq!(decimal_string(false, "123", 2), "1.23E+4");
    assert_eq!(
        decimal_string(false, "12345678901234567890", 0),
        "12345678901234567890"
    );
}

#[test]
fn durations_print_as_python_and_pandas_print_them() {
    assert_eq!(timedelta_text(86_403_000_005), "24:00:03.000005");
    assert_eq!(timedelta_text(-1_000_000), "-0:00:01");
    assert_eq!(timedelta_text(1_500_000), "0:00:01.500000");
    assert_eq!(timedelta_isoformat(1_000_000_001), "P0DT0H0M1.000000001S");
    assert_eq!(timedelta_isoformat(-5), "P-1DT23H59M59.999999995S");
    assert_eq!(timedelta_isoformat(86_400_000_000_000), "P1DT0H0M0S");
    assert_eq!(timedelta_isoformat(3000), "P0DT0H0M0.000003S");
}

#[test]
fn arrow_values_print_as_the_python_source_wrote_them() {
    let at = |array: ArrayRef, row: usize| values::value(array.as_ref(), row).unwrap();
    let ns: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
        1_704_070_923_456_789_123,
        1_704_067_200_000_000_005,
        1_704_070_923_456_789_000,
    ]));
    assert_eq!(at(ns.clone(), 0), s("2024-01-01T01:02:03.456789123"));
    assert_eq!(at(ns.clone(), 1), s("2024-01-01T00:00:00.000000005"));
    assert_eq!(at(ns, 2), s("2024-01-01T01:02:03.456789"));
    let zoned: ArrayRef = Arc::new(
        TimestampSecondArray::from(vec![1_719_835_200, 0]).with_timezone("America/New_York"),
    );
    assert_eq!(at(zoned.clone(), 0), s("2024-07-01T08:00:00-04:00"));
    assert_eq!(at(zoned, 1), s("1969-12-31T19:00:00-05:00"));
    // Polars failed on a fixed offset: read.
    let offset: ArrayRef = Arc::new(TimestampSecondArray::from(vec![0]).with_timezone("+05:30"));
    assert_eq!(at(offset, 0), s("1970-01-01T05:30:00+05:30"));
    // Polars made these null: read.
    let time: ArrayRef = Arc::new(Time32SecondArray::from(vec![3723]));
    assert_eq!(at(time, 0), s("01:02:03"));
    let date: ArrayRef = Arc::new(Date32Array::from(vec![-719_162]));
    assert_eq!(at(date, 0), s("0001-01-01"));
    let decimal: ArrayRef = Arc::new(
        Decimal128Array::from(vec![150, -1])
            .with_precision_and_scale(10, 2)
            .unwrap(),
    );
    assert_eq!(at(decimal.clone(), 0).simplejson(), "1.50");
    assert_eq!(at(decimal, 1).simplejson(), "-0.01");
    let duration: ArrayRef = Arc::new(DurationNanosecondArray::from(vec![-5]));
    assert_eq!(at(duration, 0), s("P-1DT23H59M59.999999995S"));
    let dictionary: ArrayRef = Arc::new(
        vec![Some("x"), None, Some("y")]
            .into_iter()
            .collect::<arrow_array::DictionaryArray<arrow_array::types::Int32Type>>(),
    );
    assert_eq!(at(dictionary.clone(), 2), s("y"));
    assert_eq!(at(dictionary, 1), PyValue::Null);
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
    assert_eq!(at(ints.clone(), 0), i("1"));
    assert_eq!(at(ints, 1), PyValue::Null);
    let text: ArrayRef = Arc::new(StringArray::from(vec!["ñ"]));
    assert_eq!(at(text, 0), s("ñ"));
}

#[test]
fn streams_are_named_as_the_python_sources_named_them() {
    assert_eq!(s3_stream_id("lake/orders/2024/a.csv"), "lake_orders_2024");
    assert_eq!(s3_stream_id("a.csv"), "");
    assert_eq!(gcs_stream_id("data/orders.v2.csv"), "data/orders_v2");
    assert_eq!(gcs_stream_id("noext"), "");
}

mod with_a_store {
    use std::sync::Arc;

    use mage_singer::PyValue;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

    use crate::singer::Program;
    use crate::singer::source::FileSource;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    }

    fn source(runtime: &tokio::runtime::Runtime, objects: &[(&str, &[u8])]) -> FileSource {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        runtime.block_on(async {
            for (key, body) in objects {
                store
                    .put(&Path::from(*key), PutPayload::from(body.to_vec()))
                    .await
                    .unwrap();
            }
        });
        let config = PyValue::parse(r#"{"container_name": "c", "prefix": "lake/"}"#).unwrap();
        FileSource::with_store(
            runtime.handle().clone(),
            Program::AzureBlobStorage,
            store,
            &config,
        )
    }

    /// As `sources/azure_blob_storage`: one stream, named after the first blob's folders and
    /// typed by it; a sync reads every blob under the prefix.
    #[test]
    fn azure_reads_every_blob_under_the_prefix_as_one_stream() {
        let runtime = runtime();
        let source = source(
            &runtime,
            &[
                ("lake/orders/a.csv", b"n,s\n1,x\n"),
                ("lake/orders/b.csv", b"n,s,extra\n2,y,e\n"),
                ("lake/other/c.csv", b"n\n3\n"),
                ("lake/zz-notes.txt", b"n\n9\n"),
                ("elsewhere/d.csv", b"n\n4\n"),
            ],
        );
        let catalog = source.discover().unwrap();
        let streams = catalog.get("streams").and_then(PyValue::as_list).unwrap();
        assert_eq!(streams.len(), 1);
        let stream = &streams[0];
        assert_eq!(
            stream.get("tap_stream_id"),
            Some(&PyValue::Str("lake_orders".into()))
        );
        assert_eq!(
            stream.get("schema").unwrap().dumps(),
            r#"{"properties": {"n": {"type": ["null", "integer"]}, "s": {"type": ["null", "string"]}}, "type": "object"}"#
        );
        // No _s3_last_modified and no valid-replication-keys, as the Python source.
        assert!(!stream.dumps().contains("_s3_last_modified"));
        assert!(!stream.dumps().contains("valid-replication-keys"));

        let mut selected = catalog.clone();
        let mut entry = stream.clone();
        let metadata: Vec<PyValue> = entry
            .get("metadata")
            .and_then(PyValue::as_list)
            .unwrap()
            .iter()
            .map(|m| {
                let mut m = m.clone();
                let mut inner = m.get("metadata").unwrap().clone();
                inner.set("selected", PyValue::Bool(true));
                m.set("metadata", inner);
                m
            })
            .collect();
        entry.set("metadata", PyValue::List(metadata));
        selected.set("streams", PyValue::List(vec![entry]));
        let mut out: Vec<u8> = Vec::new();
        let mut log = |_: &str, _: &str, _: PyValue| {};
        let counts = source
            .sync(&selected, None, None, &mut out, &mut log)
            .unwrap();
        assert_eq!(counts, vec![("lake_orders".to_string(), 3)]);
        let records: Vec<String> = String::from_utf8(out)
            .unwrap()
            .lines()
            .filter(|l| l.starts_with(r#"{"type": "RECORD""#))
            .map(str::to_string)
            .collect();
        assert_eq!(
            records,
            [
                r#"{"type": "RECORD", "stream": "lake_orders", "record": {"n": 1, "s": "x"}}"#,
                r#"{"type": "RECORD", "stream": "lake_orders", "record": {"n": 2, "s": "y"}}"#,
                r#"{"type": "RECORD", "stream": "lake_orders", "record": {"n": 3, "s": null}}"#,
            ]
        );
    }

    #[test]
    fn azure_connection_strings_become_the_account() {
        use crate::singer::{azure_builder, connection_pairs};
        assert_eq!(
            connection_pairs(
                "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=a2V5==;EndpointSuffix=core.windows.net"
            ),
            [
                ("DefaultEndpointsProtocol".to_string(), "https".to_string()),
                ("AccountName".to_string(), "acct".to_string()),
                ("AccountKey".to_string(), "a2V5==".to_string()),
                ("EndpointSuffix".to_string(), "core.windows.net".to_string()),
            ]
        );
        for connection in [
            "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=a2V5;EndpointSuffix=core.windows.net",
            "BlobEndpoint=https://acct.blob.core.windows.net/;SharedAccessSignature=sv=2024&sig=abc",
            "UseDevelopmentStorage=true",
            "AccountName=acct;AccountKey=a2V5;EndpointSuffix=core.chinacloudapi.cn",
        ] {
            assert!(
                azure_builder(connection, "c").unwrap().build().is_ok(),
                "{connection}"
            );
        }
        let error = azure_builder("AccountKey=a2V5", "c")
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("names no AccountName"), "{error}");
    }
}
