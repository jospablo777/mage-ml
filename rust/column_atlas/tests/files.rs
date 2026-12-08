//! Text data files converted to Parquet for Column Atlas (src/files.rs, F1): each case of
//! `DATA_FILES.md`, the result read back value by value, and opened as an Atlas table.

use std::fmt::Write as _;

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
