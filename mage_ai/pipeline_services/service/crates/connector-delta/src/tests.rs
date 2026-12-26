use std::collections::BTreeMap;
use std::sync::Mutex as StdMutex;

use deltalake::arrow::array::{Array, AsArray};
use deltalake::arrow::datatypes::Int64Type;
use deltalake::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use mage_stream_core::{AssignmentEpoch, PartitionId, Position};
use mage_stream_ports::{
    Commit, Envelope, EnvelopeBuilder, PositionNames, StartPositions, Transaction,
};

use super::*;
use crate::transaction::DeltaTransaction;

/// Names partition n `t/n`, as the Kafka source names topic t's partitions.
#[derive(Default)]
struct Names {
    committed: StdMutex<Vec<(String, i64)>>,
}

impl PositionNames for Names {
    fn named(&self, commits: &[Commit]) -> Result<Vec<(String, i64)>, ConnectorError> {
        Ok(commits
            .iter()
            .map(|c| match c.position {
                Position::Offset(last) => (format!("t/{}", c.partition.0), last + 1),
                _ => unreachable!(),
            })
            .collect())
    }

    fn committed(&self, named: &[(String, i64)]) {
        self.committed.lock().unwrap().extend_from_slice(named);
    }
}

fn config(dir: &tempfile::TempDir) -> Value {
    serde_json::json!({
        "table": dir.path().join("events").display().to_string(),
        "create_table": true,
        "columns": {"amount": "decimal(10, 2)"},
        "partition_by": ["region"],
    })
}

fn batch(partition: u32, first: i64, messages: &[&str]) -> (RecordBatch, BatchMeta) {
    let mut builder = EnvelopeBuilder::new();
    for m in messages {
        builder.push(&Envelope {
            value: m.as_bytes().to_vec(),
            ..Default::default()
        });
    }
    let meta = BatchMeta {
        id: mage_stream_core::BatchId {
            partition: PartitionId(partition),
            epoch: AssignmentEpoch(1),
            seq: first.cast_unsigned(),
        },
        first: Position::Offset(first),
        last: Position::Offset(first + i64::try_from(messages.len()).unwrap_or(i64::MAX) - 1),
        records: u32::try_from(messages.len()).unwrap_or(u32::MAX),
        bytes: 0,
    };
    (builder.finish().unwrap(), meta)
}

fn commit(partition: u32, last: i64) -> Commit {
    Commit {
        partition: PartitionId(partition),
        epoch: AssignmentEpoch(1),
        position: Position::Offset(last),
    }
}

/// The table's rows as id to (region, amount as text), read from its data files.
async fn rows(config: &Value) -> BTreeMap<i64, (String, String)> {
    let settings = Settings::new(config).unwrap();
    let table = settings.load().await.unwrap();
    let mut rows = BTreeMap::new();
    for uri in table.get_file_uris().unwrap() {
        // A local table's files are paths; a URL's are file:// ones.
        let path = match url::Url::parse(&uri) {
            Ok(url) => url.to_file_path().unwrap(),
            Err(_) => std::path::PathBuf::from(&uri),
        };
        // The partition value is in the file's folder (region=eu), not in the file.
        let region = path
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("region="))
            .unwrap_or_default()
            .to_string();
        let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>();
            let amounts = batch.column_by_name("amount").unwrap();
            let amounts = deltalake::arrow::util::display::ArrayFormatter::try_new(
                amounts.as_ref(),
                &deltalake::arrow::util::display::FormatOptions::default(),
            )
            .unwrap();
            for i in 0..batch.num_rows() {
                let amount = if batch.column_by_name("amount").unwrap().is_null(i) {
                    String::new()
                } else {
                    amounts.value(i).to_string()
                };
                rows.insert(ids.value(i), (region.clone(), amount));
            }
        }
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn batches_are_committed_into_a_table_made_from_the_first_messages() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(&dir);
    let sink = DeltaSink::new(&config, "orders").unwrap();
    let (first, first_meta) = batch(
        0,
        0,
        &[
            r#"{"id": 1, "region": "eu", "amount": 12.5, "tags": ["a"]}"#,
            r#"{"id": 2, "region": "us", "amount": "7.25"}"#,
        ],
    );
    let (second, second_meta) = batch(0, 2, &[r#"{"id": 3, "region": "eu", "extra": true}"#]);
    let confirmations = vec![
        sink.queue(&first, &first_meta).await.unwrap(),
        sink.queue(&second, &second_meta).await.unwrap(),
    ];
    for confirmation in confirmations {
        confirmation.await.unwrap();
    }
    sink.flush().await;
    assert_eq!(
        rows(&config).await,
        BTreeMap::from([
            (1, ("eu".to_string(), "12.50".to_string())),
            (2, ("us".to_string(), "7.25".to_string())),
            (3, ("eu".to_string(), String::new())),
        ])
    );
    // The columns came from the first messages, with the declared type for amount; a field
    // the table does not have (extra) is left out.
    let table = Settings::new(&config).unwrap().load().await.unwrap();
    let names: Vec<String> = table
        .snapshot()
        .unwrap()
        .schema()
        .fields()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["id", "region", "amount", "tags"]);
    assert!(check(&config).await.unwrap().contains("4 columns"));
}

#[tokio::test(flavor = "multi_thread")]
async fn exactly_once_keeps_the_positions_with_the_rows_and_starts_from_them() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(&dir);
    let transaction = DeltaTransaction::new(&config, "orders").unwrap();
    let names = Arc::new(Names::default());
    transaction.name_positions_with(names.clone());
    assert_eq!(transaction.claim(&["t/0".into()]).unwrap(), vec![None]);
    let sink = transaction.sink();
    let (b, meta) = batch(0, 0, &[r#"{"id": 1, "region": "eu", "amount": 1}"#]);
    sink.write(&b, &meta).await.unwrap();
    transaction.commit(&[commit(0, 9)]).await.unwrap();
    assert_eq!(
        *names.committed.lock().unwrap(),
        vec![("t/0".to_string(), 10)]
    );

    // A restarted instance starts the partition after the committed rows.
    let restarted = DeltaTransaction::new(&config, "orders").unwrap();
    assert_eq!(
        restarted.claim(&["t/0".into(), "t/1".into()]).unwrap(),
        vec![Some(10), None]
    );
    assert_eq!(rows(&config).await.len(), 1);

    // An aborted commit's files are never part of the table.
    let (b, meta) = batch(0, 10, &[r#"{"id": 2, "region": "eu"}"#]);
    sink.write(&b, &meta).await.unwrap();
    transaction.abort().await;
    transaction.commit(&[commit(0, 10)]).await.unwrap();
    assert_eq!(rows(&config).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partition_another_instance_committed_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(&dir);
    let first = DeltaTransaction::new(&config, "orders").unwrap();
    first.name_positions_with(Arc::new(Names::default()));
    let second = DeltaTransaction::new(&config, "orders").unwrap();
    second.name_positions_with(Arc::new(Names::default()));
    // The table exists before both instances start.
    let (b, meta) = batch(1, 0, &[r#"{"id": 9, "region": "us"}"#]);
    let setup = DeltaSink::new(&config, "setup").unwrap();
    setup.write(&b, &meta).await.unwrap();

    assert_eq!(first.claim(&["t/0".into()]).unwrap(), vec![None]);
    // The partition moves to the second instance, which commits rows of it.
    assert_eq!(second.claim(&["t/0".into()]).unwrap(), vec![None]);
    let (b, meta) = batch(0, 0, &[r#"{"id": 1, "region": "eu"}"#]);
    second.sink().write(&b, &meta).await.unwrap();
    second.commit(&[commit(0, 4)]).await.unwrap();

    // The first instance, which lost the partition, commits nothing of it.
    let (b, meta) = batch(0, 0, &[r#"{"id": 2, "region": "eu"}"#]);
    first.sink().write(&b, &meta).await.unwrap();
    let error = first.commit(&[commit(0, 4)]).await.unwrap_err();
    assert!(
        error.message.contains("another instance"),
        "{}",
        error.message
    );
    let ids: Vec<i64> = rows(&config).await.into_keys().collect();
    assert_eq!(ids, vec![1, 9]);
}

#[test]
fn settings_refuse_what_delta_does_not_do() {
    let error = |config: Value| Settings::new(&config).err().unwrap().message;
    assert!(error(serde_json::json!({})).contains("need table"));
    assert!(
        error(serde_json::json!({"table": "/tmp/t", "partition_by": ["day(ts)"]}))
            .contains("partitions by a column's values")
    );
    assert!(
        error(serde_json::json!({"table": "/tmp/t", "columns": {"a": "uuid"}}))
            .contains("is not a type")
    );
    let settings = Settings::new(&serde_json::json!({
        "table": "s3://lake/events",
        "storage_options": {"AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": true},
    }))
    .unwrap();
    assert_eq!(settings.label(), "s3://lake/events");
    assert_eq!(settings.storage["AWS_ALLOW_HTTP"], "true");
}

/// The table's rows as id to its rescued data (None when nothing was rescued).
async fn rescued(config: &Value) -> BTreeMap<i64, Option<String>> {
    let table = Settings::new(config).unwrap().load().await.unwrap();
    let mut found = BTreeMap::new();
    for uri in table.get_file_uris().unwrap() {
        let path = match url::Url::parse(&uri) {
            Ok(url) => url.to_file_path().unwrap(),
            Err(_) => std::path::PathBuf::from(&uri),
        };
        let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>();
            let column = batch.column_by_name("_rescued").unwrap();
            let texts = deltalake::arrow::util::display::ArrayFormatter::try_new(
                column.as_ref(),
                &deltalake::arrow::util::display::FormatOptions::default(),
            )
            .unwrap();
            for i in 0..batch.num_rows() {
                let text = (!column.is_null(i)).then(|| texts.value(i).to_string());
                found.insert(ids.value(i), text);
            }
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_values_and_unknown_fields_are_rescued() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&dir);
    config["rescued_data_column"] = "_rescued".into();
    let sink = DeltaSink::new(&config, "orders").unwrap();
    let (first, first_meta) = batch(0, 0, &[r#"{"id": 1, "region": "eu", "amount": 12.5}"#]);
    let (second, second_meta) = batch(
        0,
        1,
        &[
            r#"{"id": 2, "region": "eu", "amount": "12,5", "extra": true}"#,
            r#"{"id": 3, "region": "us", "amount": 1, "extra": null}"#,
        ],
    );
    for (b, m) in [(&first, &first_meta), (&second, &second_meta)] {
        sink.queue(b, m).await.unwrap().await.unwrap();
    }
    sink.flush().await;
    let found = rescued(&config).await;
    assert_eq!(found[&1], None);
    assert_eq!(found[&3], None);
    let row: Value = serde_json::from_str(found[&2].as_deref().unwrap()).unwrap();
    assert_eq!(row, serde_json::json!({"amount": "12,5", "extra": true}));
    // The refused amount is null; the row is kept.
    assert_eq!(rows(&config).await[&2], ("eu".to_string(), String::new()));

    // A table made before without the column says so.
    let other = tempfile::tempdir().unwrap();
    let plain = self::config(&other);
    let first_sink = DeltaSink::new(&plain, "plain").unwrap();
    first_sink
        .queue(&first, &first_meta)
        .await
        .unwrap()
        .await
        .unwrap();
    first_sink.flush().await;
    let mut asking = plain.clone();
    asking["rescued_data_column"] = "_rescued".into();
    let error = DeltaSink::new(&asking, "plain")
        .unwrap()
        .queue(&second, &second_meta)
        .await
        .err()
        .expect("refused");
    assert!(
        error.message.contains("no column _rescued"),
        "{}",
        error.message
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_number_in_a_time_column_needs_its_unit() {
    // Epoch milliseconds were read as microseconds: a time of today became January 1970.
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&dir);
    config["columns"] = serde_json::json!({"at": "timestamp", "day": "date"});
    let messages = [
        r#"{"id": 1, "region": "eu", "at": 1766700000123, "day": 1766700000123}"#,
        r#"{"id": 2, "region": "eu", "at": "2025-12-25T22:00:00.5Z", "day": "2025-12-25"}"#,
    ];
    let (b, m) = batch(0, 0, &messages);
    let error = DeltaSink::new(&config, "orders")
        .unwrap()
        .write(&b, &m)
        .await
        .unwrap_err();
    assert!(
        !error.retryable && error.message.contains("Set timestamp_unit"),
        "{error:?}"
    );
    config["timestamp_unit"] = "ms".into();
    let sink = DeltaSink::new(&config, "orders").unwrap();
    sink.write(&b, &m).await.unwrap();
    let table = Settings::new(&config).unwrap().load().await.unwrap();
    let mut found = Vec::new();
    for uri in table.get_file_uris().unwrap() {
        let path = match url::Url::parse(&uri) {
            Ok(url) => url.to_file_path().unwrap(),
            Err(_) => std::path::PathBuf::from(&uri),
        };
        let file = std::fs::File::open(&path).unwrap();
        for batch in ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            let text = |name: &str, row: usize| {
                let options = deltalake::arrow::util::display::FormatOptions::default();
                deltalake::arrow::util::display::ArrayFormatter::try_new(
                    batch.column_by_name(name).unwrap().as_ref(),
                    &options,
                )
                .unwrap()
                .value(row)
                .to_string()
            };
            for row in 0..batch.num_rows() {
                found.push(format!(
                    "{} {} {}",
                    text("id", row),
                    text("at", row),
                    text("day", row)
                ));
            }
        }
    }
    found.sort();
    assert_eq!(
        found,
        [
            "1 2025-12-25T22:00:00.123Z 2025-12-25",
            "2 2025-12-25T22:00:00.500Z 2025-12-25"
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn new_fields_become_columns_with_add_columns() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&dir);
    config["schema_evolution"] = "add_columns".into();
    let sink = DeltaSink::new(&config, "orders").unwrap();
    let (first, first_meta) = batch(0, 0, &[r#"{"id": 1, "region": "eu", "amount": 1}"#]);
    let (second, second_meta) = batch(
        0,
        1,
        &[r#"{"id": 2, "region": "eu", "amount": 2, "note": "late", "units": 3, "gone": null}"#],
    );
    for (b, m) in [(&first, &first_meta), (&second, &second_meta)] {
        sink.queue(b, m).await.unwrap().await.unwrap();
    }
    sink.flush().await;
    let table = Settings::new(&config).unwrap().load().await.unwrap();
    let fields: Vec<(String, String)> = table
        .snapshot()
        .unwrap()
        .schema()
        .fields()
        .map(|f| (f.name().clone(), f.data_type().to_string()))
        .collect();
    assert_eq!(
        fields.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
        ["id", "region", "amount", "note", "units"]
    );
    assert!(fields[4].1.contains("long"), "{fields:?}");
    assert_eq!(rows(&config).await.len(), 2);
    assert!(
        Settings::new(&serde_json::json!({"table": dir.path().display().to_string(), "schema_evolution": "widen"}))
            .err()
            .unwrap()
            .message
            .contains("add_columns or none")
    );
}
