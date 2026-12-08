use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use mage_stream_ports::{
    BatchLimits, Commit, CommitOutcome, Source, SourceEvent, StartPositions, read_envelope,
};
use serde_json::{Value, json};

use super::*;

fn limits(max_records: usize) -> BatchLimits {
    BatchLimits {
        max_records,
        max_bytes: 1 << 20,
        max_wait: Duration::from_millis(50),
    }
}

fn config(dir: &tempfile::TempDir, more: &Value) -> Value {
    let mut config = json!({
        "url": format!("file://{}", dir.path().display()),
        "settle_seconds": 0,
        "poll_seconds": 0.1,
    });
    for (k, v) in more.as_object().unwrap() {
        config[k] = v.clone();
    }
    config
}

fn write(dir: &tempfile::TempDir, name: &str, body: &[u8]) {
    let path = dir.path().join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, body).unwrap();
    // Files found at once are read oldest first; space their times apart.
    std::thread::sleep(Duration::from_millis(15));
}

fn parquet(rows: &[(i64, &str)]) -> Vec<u8> {
    parquet_with(rows, parquet::basic::Compression::UNCOMPRESSED)
}

fn parquet_with(rows: &[(i64, &str)], compression: parquet::basic::Compression) -> Vec<u8> {
    use arrow_array::{Int64Array, StringArray};
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
        arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
    ]));
    let batch = arrow_array::RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let mut out = Vec::new();
    let properties = parquet::file::properties::WriterProperties::builder()
        .set_compression(compression)
        .build();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut out, schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    out
}

/// Reads batches until `count` messages arrived; returns them with each batch's last
/// position.
async fn read(source: &mut FileSource, count: usize) -> (Vec<Value>, Vec<i64>) {
    let mut messages = Vec::new();
    let mut lasts = Vec::new();
    for _ in 0..400 {
        match source.next_event().await.unwrap() {
            SourceEvent::Batch { batch, meta } => {
                for envelope in read_envelope(&batch).unwrap() {
                    messages.push(serde_json::from_slice(&envelope.value).unwrap());
                }
                if let Position::Offset(last) = meta.last {
                    lasts.push(last);
                }
                if messages.len() >= count {
                    break;
                }
            }
            SourceEvent::Assigned { .. } | SourceEvent::Idle => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    (messages, lasts)
}

async fn commit(source: &mut FileSource, last: i64) {
    let epoch = AssignmentEpoch(source.epoch);
    let outcome = source
        .commit(&[Commit {
            partition: PartitionId(0),
            epoch,
            position: Position::Offset(last),
        }])
        .await;
    assert_eq!(outcome, CommitOutcome::Committed);
}

#[tokio::test]
async fn files_of_each_format_are_read_once_in_the_order_they_came() {
    let dir = tempfile::tempdir().unwrap();
    write(&dir, "a.csv", b"id,name,amount\n1,ana,2.5\n2,bo,3\n");
    write(
        &dir,
        "b.jsonl",
        b"{\"id\": 3, \"name\": \"cy\"}\n\n{\"id\": 4, \"name\": \"di\"}\n",
    );
    write(&dir, "c.parquet", &parquet(&[(5, "ed")]));
    write(&dir, "notes.txt", b"not data");
    let log = Arc::new(MemoryFileLog::default());
    let mut source = FileSource::new(
        &config(&dir, &json!({"pattern": "*.*sv"})),
        limits(100),
        log.clone(),
        None,
    )
    .unwrap();
    let (rows, _) = read(&mut source, 2).await;
    // CSV types are inferred from the file: numbers stay numbers.
    assert_eq!(
        rows,
        vec![
            json!({"id": 1, "name": "ana", "amount": 2.5}),
            json!({"id": 2, "name": "bo", "amount": 3.0}),
        ]
    );
    drop(source);

    let log = Arc::new(MemoryFileLog::default());
    let mut source =
        FileSource::new(&config(&dir, &json!({})), limits(100), log.clone(), None).unwrap();
    let error = loop {
        match source.next_event().await {
            Ok(SourceEvent::Batch { .. } | SourceEvent::Assigned { .. } | SourceEvent::Idle) => {}
            Ok(other) => panic!("unexpected {other:?}"),
            Err(error) => break error,
        }
    };
    // Every file matches the default pattern; a text file has no format to read it by.
    assert!(
        error.message.contains("notes.txt has no extension"),
        "{}",
        error.message
    );

    std::fs::remove_file(dir.path().join("notes.txt")).unwrap();
    let log = Arc::new(MemoryFileLog::default());
    let mut source =
        FileSource::new(&config(&dir, &json!({})), limits(100), log.clone(), None).unwrap();
    let (rows, _) = read(&mut source, 5).await;
    let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(ids, vec![1, 2, 3, 4, 5]);
    assert_eq!(log.load().unwrap().len(), 3);
    assert_eq!(source.waiting(), 0);
}

#[tokio::test]
async fn a_restart_reads_on_from_the_committed_row_and_finds_new_files() {
    let dir = tempfile::tempdir().unwrap();
    let body: String = (0..10).fold(String::new(), |mut out, i| {
        let _ = writeln!(out, "{{\"id\": {i}}}");
        out
    });
    write(&dir, "landing/day1.jsonl", body.as_bytes());
    let log = Arc::new(MemoryFileLog::default());
    let settings = config(
        &dir,
        &json!({"pattern": "landing/*.jsonl", "file_column": "_file"}),
    );
    let mut source = FileSource::new(&settings, limits(4), log.clone(), None).unwrap();
    let (rows, lasts) = read(&mut source, 4).await;
    assert_eq!(rows.len(), 4);
    assert!(
        rows[0]["_file"]
            .as_str()
            .unwrap()
            .ends_with("landing/day1.jsonl")
    );
    // The first batch is in the sinks; a restart starts after it, in the middle of the file.
    commit(&mut source, lasts[0]).await;
    drop(source);

    write(&dir, "landing/day2.jsonl", b"{\"id\": 100}\n");
    let mut source = FileSource::new(&settings, limits(100), log.clone(), None).unwrap();
    let (rows, _) = read(&mut source, 7).await;
    let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(ids, vec![4, 5, 6, 7, 8, 9, 100]);
}

#[tokio::test]
async fn start_latest_leaves_the_files_already_there() {
    let dir = tempfile::tempdir().unwrap();
    write(&dir, "old.jsonl", b"{\"id\": 1}\n");
    let log = Arc::new(MemoryFileLog::default());
    let settings = config(&dir, &json!({"start": "latest"}));
    let mut source = FileSource::new(&settings, limits(100), log.clone(), None).unwrap();
    assert!(matches!(
        source.next_event().await.unwrap(),
        SourceEvent::Assigned { .. }
    ));
    write(&dir, "new.jsonl", b"{\"id\": 2}\n");
    let (rows, _) = read(&mut source, 1).await;
    assert_eq!(rows, vec![json!({"id": 2})]);
}

struct KeptAt(i64);

impl StartPositions for KeptAt {
    fn claim(&self, partitions: &[String]) -> Result<Vec<Option<i64>>, ConnectorError> {
        assert_eq!(partitions, [PARTITION_NAME.to_string()]);
        Ok(vec![Some(self.0)])
    }
}

#[tokio::test]
async fn exactly_once_starts_where_the_sink_kept_the_position() {
    let dir = tempfile::tempdir().unwrap();
    write(&dir, "a.jsonl", b"{\"id\": 1}\n{\"id\": 2}\n");
    write(&dir, "b.jsonl", b"{\"id\": 3}\n");
    let log = Arc::new(MemoryFileLog::default());
    let settings = config(&dir, &json!({}));
    // Find both files first, as an earlier run did.
    let mut first = FileSource::new(&settings, limits(100), log.clone(), None).unwrap();
    read(&mut first, 3).await;
    drop(first);
    // The sink kept the position after a.jsonl's first row.
    let mut source = FileSource::new(
        &settings,
        limits(100),
        log.clone(),
        Some(Arc::new(KeptAt((position_of(0, 1)).cast_signed()))),
    )
    .unwrap();
    let (rows, lasts) = read(&mut source, 2).await;
    assert_eq!(rows, vec![json!({"id": 2}), json!({"id": 3})]);
    // The sink names the position; the log keeps none of its own.
    let named = source
        .position_names()
        .named(&[Commit {
            partition: PartitionId(0),
            epoch: AssignmentEpoch(1),
            position: Position::Offset(*lasts.last().unwrap()),
        }])
        .unwrap();
    assert_eq!(
        named,
        vec![(
            PARTITION_NAME.to_string(),
            (position_of(1, 1)).cast_signed()
        )]
    );
    commit(&mut source, *lasts.last().unwrap()).await;
    assert_eq!(log.committed().unwrap(), None);
}

#[tokio::test]
async fn a_file_still_being_written_waits_and_a_bad_one_names_itself() {
    let dir = tempfile::tempdir().unwrap();
    write(&dir, "fresh.jsonl", b"{\"id\": 1}\n");
    let log = Arc::new(MemoryFileLog::default());
    let mut source = FileSource::new(
        &config(&dir, &json!({"settle_seconds": 60})),
        limits(100),
        log.clone(),
        None,
    )
    .unwrap();
    for _ in 0..5 {
        assert!(!matches!(
            source.next_event().await.unwrap(),
            SourceEvent::Batch { .. }
        ));
    }
    assert!(log.load().unwrap().is_empty());

    write(&dir, "broken.parquet", b"not parquet");
    let log = Arc::new(MemoryFileLog::default());
    let mut source = FileSource::new(
        &config(&dir, &json!({"pattern": "*.parquet"})),
        limits(100),
        log,
        None,
    )
    .unwrap();
    let error = loop {
        match source.next_event().await {
            Ok(_) => {}
            Err(error) => break error,
        }
    };
    assert!(
        error.message.contains("broken.parquet cannot be read"),
        "{}",
        error.message
    );
}

#[test]
fn settings_and_patterns() {
    let fail = |c: Value| FileSettings::new(&c).err().unwrap().message;
    assert!(fail(json!({})).contains("need url"));
    assert!(fail(json!({"url": "file:///x", "format": "xml"})).contains("use csv"));
    assert!(fail(json!({"url": "file:///x", "start": "now"})).contains("earliest"));
    let settings =
        FileSettings::new(&json!({"url": "file:///x", "pattern": "2026/*/*.csv"})).unwrap();
    assert!(settings.matches("2026/01/a.csv"));
    assert!(!settings.matches("2026/01/02/a.csv"));
    assert!(!settings.matches("2025/01/a.csv"));
    let any = FileSettings::new(&json!({"url": "file:///x", "pattern": "**/*.parquet"})).unwrap();
    assert!(any.matches("a.parquet") && any.matches("x/y/z.parquet"));
    assert!(!any.matches("x/y/z.csv"));
    assert_eq!(split_position(position_of(7, 3)), (7, 3));
}

#[tokio::test]
async fn parquet_files_of_every_common_codec_are_read() {
    use parquet::basic::{Compression, GzipLevel, ZstdLevel};
    let dir = tempfile::tempdir().unwrap();
    let codecs = [
        ("snappy", Compression::SNAPPY),
        ("zstd", Compression::ZSTD(ZstdLevel::default())),
        ("gzip", Compression::GZIP(GzipLevel::default())),
        ("lz4", Compression::LZ4_RAW),
        ("none", Compression::UNCOMPRESSED),
    ];
    for (i, (name, codec)) in codecs.iter().enumerate() {
        write(
            &dir,
            &format!("{name}.parquet"),
            &parquet_with(&[(i64::try_from(i).unwrap_or(i64::MAX), name)], *codec),
        );
    }
    let log = Arc::new(MemoryFileLog::default());
    let mut source = FileSource::new(&config(&dir, &json!({})), limits(100), log, None).unwrap();
    let (rows, _) = read(&mut source, codecs.len()).await;
    let names: Vec<&str> = rows.iter().map(|r| r["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["snappy", "zstd", "gzip", "lz4", "none"]);
}
