//! A folder of Parquet files as one Column Atlas table (F1): a dataset partitioned as Spark,
//! Hive and Polars write it, its `key=value` folders as columns, marker files left out.

use column_atlas_native::engine::{Table, DEFAULT_ORDER_CACHE_BYTES};
use polars::prelude::*;
use tempfile::TempDir;

fn write(path: &std::path::Path, ids: &[i64]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut frame =
        df!("id" => ids, "amount" => ids.iter().map(|i| *i as f64 / 2.0).collect::<Vec<_>>())
            .unwrap();
    ParquetWriter::new(std::fs::File::create(path).unwrap())
        .finish(&mut frame)
        .unwrap();
}

#[test]
fn a_partitioned_folder_opens_with_its_partitions_as_columns() {
    let dir = TempDir::new().unwrap();
    // A folder above the dataset with = in its name is not a partition.
    let root = dir.path().join("team=data").join("sales");
    for (year, month, ids) in [(2025, 1, [1, 2]), (2025, 2, [3, 4]), (2026, 1, [5, 6])] {
        write(
            &root.join(format!("year={year}/month={month}/part-0.parquet")),
            &ids,
        );
    }
    // Spark's markers: not data.
    std::fs::write(root.join("_SUCCESS"), b"").unwrap();
    std::fs::write(root.join("year=2025/.part-0.parquet.crc"), b"x").unwrap();

    let table = Table::open(root.to_str().unwrap(), DEFAULT_ORDER_CACHE_BYTES).unwrap();
    assert_eq!(table.row_count(), 6);
    let names: Vec<&str> = table.columns().iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "amount", "year", "month"]);
}

#[test]
fn a_folder_without_parquet_files_says_so() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("notes.txt"), b"x").unwrap();
    let error = Table::open(dir.path().to_str().unwrap(), DEFAULT_ORDER_CACHE_BYTES)
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("holds no Parquet files"), "{error}");
}
