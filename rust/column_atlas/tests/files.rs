//! Text data files converted to Parquet for Column Atlas (src/files.rs, F1): each case of
//! `DATA_FILES.md`, the result read back value by value, and opened as an Atlas table.

use std::fmt::Write as _;
use std::io::Write as _;

use column_atlas_native::engine::{Table, DEFAULT_ORDER_CACHE_BYTES};
use column_atlas_native::files::{convert_text_table, INFER_ROWS};
use column_atlas_native::AtlasError;
use polars::prelude::*;
use serde_json::Value;
use tempfile::TempDir;

struct Case {
    dir: TempDir,
    source: String,
    target: String,
}

fn case(name: &str, bytes: &[u8]) -> Case {
    let dir = TempDir::new().unwrap();
    let source = dir.path().join(name);
    std::fs::write(&source, bytes).unwrap();
    let target = dir.path().join("converted.parquet");
    Case {
        source: source.to_string_lossy().to_string(),
        target: target.to_string_lossy().to_string(),
        dir,
    }
}

impl Case {
    fn convert(&self) -> Result<Value, AtlasError> {
        convert_text_table(&self.source, &self.target)
    }

    fn read(&self) -> DataFrame {
        ParquetReader::new(std::fs::File::open(&self.target).unwrap())
            .finish()
            .unwrap()
    }

    fn leftovers(&self) -> Vec<String> {
        std::fs::read_dir(self.dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.contains("converted"))
            .collect()
    }
}

fn texts(frame: &DataFrame, column: &str) -> Vec<Option<String>> {
    frame
        .column(column)
        .unwrap()
        .str()
        .unwrap()
        .iter()
        .map(|value| value.map(str::to_string))
        .collect()
}

#[test]
fn types_are_inferred_and_values_kept() {
    let c = case(
        "orders.csv",
        b"id,amount,name,paid,day,at\n\
          1,14.5,Ana,true,2026-01-13,2026-01-13 05:50:00\n\
          2,,\"Lopez, Jr.\",false,2026-02-01,2026-02-01 10:00:00\n\
          3,-0.25,\"two\nlines\",true,2026-03-31,2026-03-31 23:59:59\n",
    );
    assert_eq!(c.convert().unwrap()["as_text"], Value::Null);
    let frame = c.read();
    let types: Vec<String> = frame
        .dtypes()
        .iter()
        .map(std::string::ToString::to_string)
        .collect();
    assert_eq!(types[..5], ["i64", "f64", "str", "bool", "date"]);
    assert!(types[5].starts_with("datetime"), "{types:?}");
    assert_eq!(frame.height(), 3);
    let amounts: Vec<Option<f64>> = frame
        .column("amount")
        .unwrap()
        .f64()
        .unwrap()
        .iter()
        .collect();
    assert_eq!(amounts, [Some(14.5), None, Some(-0.25)]);
    // Quoted separators and line breaks stay inside their value.
    assert_eq!(
        texts(&frame, "name"),
        [
            Some("Ana".into()),
            Some("Lopez, Jr.".into()),
            Some("two\nlines".into())
        ]
    );
    assert_eq!(c.leftovers(), ["converted.parquet"]);
}

#[test]
fn a_value_past_the_inference_rows_reads_the_file_as_text_and_says_why() {
    let mut text = String::from("code,label\n");
    for i in 0..INFER_ROWS + 5 {
        let _ = writeln!(text, "{i},row {i}");
    }
    text.push_str("N/A,late\n");
    let c = case("late.csv", text.as_bytes());
    let answer = c.convert().unwrap();
    let reason = answer["as_text"].as_str().expect("a reason");
    assert!(!reason.is_empty());
    assert!(!reason.contains(&c.source), "{reason}");
    let frame = c.read();
    let codes = texts(&frame, "code");
    // Every value, the late one included: nothing turned into a null.
    assert_eq!(codes.len(), INFER_ROWS + 6);
    assert_eq!(codes[0].as_deref(), Some("0"));
    assert_eq!(codes.last().unwrap().as_deref(), Some("N/A"));
    assert!(codes.iter().all(Option::is_some));
}

#[test]
fn a_byte_order_mark_is_not_part_of_the_first_name() {
    let c = case("bom.csv", b"\xEF\xBB\xBFid,v\n1,2\n");
    c.convert().unwrap();
    let names: Vec<String> = c
        .read()
        .get_column_names()
        .iter()
        .map(std::string::ToString::to_string)
        .collect();
    assert_eq!(names, ["id", "v"]);
}

#[test]
fn a_header_alone_gives_the_columns_without_rows() {
    let c = case("header.csv", b"id,name\n");
    c.convert().unwrap();
    let frame = c.read();
    assert_eq!(frame.height(), 0);
    assert_eq!(frame.width(), 2);
}

#[test]
fn an_empty_file_gives_an_empty_table() {
    let c = case("empty.csv", b"");
    c.convert().unwrap();
    let table = Table::open(&c.target, DEFAULT_ORDER_CACHE_BYTES).unwrap();
    assert_eq!(table.row_count(), 0);
}

#[test]
fn text_that_is_not_utf8_is_refused_without_the_path() {
    let c = case("latin.csv", b"name\nJos\xE9\n");
    let error = c.convert().unwrap_err();
    assert!(matches!(error, AtlasError::Invalid(_)), "{error:?}");
    assert!(!error.message().contains(&c.source), "{error}");
    assert!(c.leftovers().is_empty(), "{:?}", c.leftovers());
}

#[test]
fn a_row_with_more_fields_than_the_header_is_refused() {
    let c = case("ragged.csv", b"a,b\n1,2\n3,4,5\n");
    let error = c.convert().unwrap_err();
    assert!(matches!(error, AtlasError::Invalid(_)), "{error:?}");
    assert!(c.leftovers().is_empty());
}

#[test]
fn tabs_and_json_lines() {
    let c = case("t.tsv", b"a\tb\n1\tx y\n");
    c.convert().unwrap();
    assert_eq!(texts(&c.read(), "b"), [Some("x y".into())]);

    let c = case(
        "events.jsonl",
        b"{\"id\": 1, \"tag\": \"a\"}\n{\"id\": 2, \"tag\": null}\n",
    );
    c.convert().unwrap();
    let frame = c.read();
    assert_eq!(frame.height(), 2);
    assert_eq!(texts(&frame, "tag"), [Some("a".into()), None]);

    let c = case("broken.ndjson", b"{\"id\": 1}\n{\"id\": \n");
    assert!(c.convert().is_err());
    assert!(c.leftovers().is_empty());
}

#[test]
fn a_converted_file_opens_as_an_atlas_table() {
    let mut text = String::from("id,score,group\n");
    for i in 0..5000 {
        let _ = writeln!(text, "{i},{},{}", i as f64 / 10.0, ["a", "b", "c"][i % 3]);
    }
    let c = case("scores.csv", text.as_bytes());
    c.convert().unwrap();
    let table = Table::open(&c.target, DEFAULT_ORDER_CACHE_BYTES).unwrap();
    assert_eq!(table.row_count(), 5000);
    let names: Vec<&str> = table.columns().iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "score", "group"]);
}

#[test]
fn a_long_value_is_kept_whole() {
    let long = "x".repeat(2 * 1024 * 1024);
    let c = case("long.csv", format!("id,blob\n1,{long}\n").as_bytes());
    c.convert().unwrap();
    assert_eq!(
        texts(&c.read(), "blob")[0].as_ref().map(String::len),
        Some(long.len())
    );
}

#[test]
fn other_files_and_missing_ones_are_refused() {
    let c = case("data.parquet", b"PAR1");
    assert!(matches!(c.convert(), Err(AtlasError::Invalid(_))));
    let missing = convert_text_table("/nonexistent/x.csv", "/nonexistent/y.parquet");
    assert!(matches!(missing, Err(AtlasError::Invalid(_))));
}

fn ints(frame: &DataFrame, column: &str) -> Vec<Option<i64>> {
    frame
        .column(column)
        .unwrap()
        .i64()
        .unwrap()
        .iter()
        .collect()
}

#[test]
fn compressed_text_converts_as_the_plain_file_does() {
    let text = b"id,name\n1,ana\n2,bo\n";
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(text).unwrap();
    let gzipped = case("orders.csv.gz", &gz.finish().unwrap());
    assert_eq!(gzipped.convert().unwrap()["as_text"], Value::Null);
    assert_eq!(ints(&gzipped.read(), "id"), [Some(1), Some(2)]);
    assert_eq!(
        texts(&gzipped.read(), "name"),
        [Some("ana".into()), Some("bo".into())]
    );
    // No decompressed copy is left beside the result.
    assert_eq!(gzipped.leftovers(), ["converted.parquet"]);

    let zstd = case(
        "orders.TSV.zst",
        &zstd::encode_all(&b"id\tname\n7\tcy\n"[..], 3).unwrap(),
    );
    zstd.convert().unwrap();
    assert_eq!(ints(&zstd.read(), "id"), [Some(7)]);

    // A file that decompresses past the limit is refused, not written out in full.
    let mut big = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    big.write_all(&vec![b'1'; 4 << 20]).unwrap();
    let bomb = case("bomb.csv.gz", &big.finish().unwrap());
    // The other conversions of this binary decompress less than the limit set here.
    std::env::set_var(column_atlas_native::files::MAX_PLAIN_VARIABLE, "1000000");
    let error = bomb.convert().unwrap_err().to_string();
    std::env::remove_var(column_atlas_native::files::MAX_PLAIN_VARIABLE);
    assert!(error.contains("decompresses to more than 0 MB"), "{error}");
    assert!(bomb.leftovers().is_empty(), "{:?}", bomb.leftovers());

    let broken = case("orders.csv.gz", b"not gzip at all");
    let error = broken.convert().unwrap_err().to_string();
    assert!(
        error.contains("could not be decompressed (gzip)"),
        "{error}"
    );
    assert!(broken.leftovers().is_empty(), "{:?}", broken.leftovers());
}

#[test]
fn a_json_array_of_rows_converts_one_element_at_a_time() {
    let rows = case(
        "orders.json",
        br#" [ {"id": 1, "tags": ["a"]}, {"id": 2, "name": "bo"} ] "#,
    );
    rows.convert().unwrap();
    let frame = rows.read();
    assert_eq!(ints(&frame, "id"), [Some(1), Some(2)]);
    assert_eq!(texts(&frame, "name"), [None, Some("bo".into())]);
    assert_eq!(rows.leftovers(), ["converted.parquet"]);

    for (text, expected) in [
        (&br#"{"id": 1}"#[..], "Not a JSON array of rows"),
        (br#"[{"id": 1}, 2]"#, "element 2 is not an object"),
        (br#"[{"id": 1}] trailing"#, "text after the array"),
        (br#"[{"id": 1}"#, "Not a JSON array of rows"),
    ] {
        let error = case("bad.json", text).convert().unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
    }
    // A gzipped array too.
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(br#"[{"id": 5}]"#).unwrap();
    let gzipped = case("rows.json.gz", &gz.finish().unwrap());
    gzipped.convert().unwrap();
    assert_eq!(ints(&gzipped.read(), "id"), [Some(5)]);
}

#[test]
fn the_first_sheet_of_a_workbook_is_typed_by_column() {
    let bytes = std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/sheets.xlsx"),
    )
    .unwrap();
    let book = case("orders.xlsx", &bytes);
    let answer = book.convert().unwrap();
    assert_eq!(answer["sheet"], "orders");
    assert_eq!(answer["sheets"], serde_json::json!(["orders", "notes"]));
    let frame = book.read();
    assert_eq!(
        frame
            .get_column_names()
            .iter()
            .map(|name| name.as_str())
            .collect::<Vec<_>>(),
        [
            "order_id",
            "amount",
            "paid",
            "ordered_at",
            "note",
            "mixed",
            "column_7",
            "order_id_2"
        ]
    );
    assert_eq!(ints(&frame, "order_id"), [Some(1), Some(2), Some(3)]);
    let amount: Vec<Option<f64>> = frame
        .column("amount")
        .unwrap()
        .f64()
        .unwrap()
        .iter()
        .collect();
    assert_eq!(amount, [Some(9.5), Some(12.0), None]);
    let paid: Vec<Option<bool>> = frame
        .column("paid")
        .unwrap()
        .bool()
        .unwrap()
        .iter()
        .collect();
    assert_eq!(paid, [Some(true), Some(false), Some(true)]);
    assert!(matches!(
        frame.column("ordered_at").unwrap().dtype(),
        DataType::Datetime(TimeUnit::Microseconds, None)
    ));
    // A number and a word in one column: text, each cell as the sheet shows it.
    assert_eq!(
        texts(&frame, "mixed"),
        [Some("1".into()), Some("two".into()), Some("3.5".into())]
    );
    assert_eq!(texts(&frame, "note")[1], None);

    let error = case("broken.xlsx", b"not a workbook")
        .convert()
        .unwrap_err()
        .to_string();
    assert!(error.contains("Not a workbook"), "{error}");
}
