use std::collections::BTreeMap;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::TryStreamExt;
use mage_stream_core::{AssignmentEpoch, BatchId, PartitionId, Position};
use mage_stream_ports::{
    Commit, Envelope, EnvelopeBuilder, PositionNames, StartPositions, Transaction,
};

use super::*;
use crate::transaction::IcebergTransaction;

/// Names partition n `t/n`, as the Kafka source names topic t's partitions.
#[derive(Default)]
struct Names {
    committed: Mutex<Vec<(String, i64)>>,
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

fn config(warehouse: &tempfile::TempDir, table: &str) -> Value {
    serde_json::json!({
        "catalog": {"type": "memory", "warehouse": format!("file://{}", warehouse.path().display())},
        "table": table,
        "create_table": true,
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
        id: BatchId {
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

/// The table's rows as (id, region, the rest as JSON), by id.
async fn rows(config: &Value) -> BTreeMap<i64, (String, String)> {
    let settings = Settings::new(config).unwrap();
    let catalog = settings.catalog().await.unwrap();
    let table = catalog.load_table(&settings.ident).await.unwrap();
    let batches: Vec<arrow_array::RecordBatch> = table
        .scan()
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = BTreeMap::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
        let regions = b.column_by_name("region").unwrap().as_string::<i32>();
        let tags = b
            .column_by_name("tags")
            .map(|c| c.as_string::<i32>().clone());
        for i in 0..b.num_rows() {
            let tag = tags
                .as_ref()
                .and_then(|t| (!t.is_null(i)).then(|| t.value(i).to_string()))
                .unwrap_or_default();
            rows.insert(ids.value(i), (regions.value(i).to_string(), tag));
        }
    }
    rows
}

async fn properties(config: &Value) -> HashMap<String, String> {
    let settings = Settings::new(config).unwrap();
    let catalog = settings.catalog().await.unwrap();
    let table = catalog.load_table(&settings.ident).await.unwrap();
    table.metadata().properties().clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn batches_queued_together_are_confirmed_by_the_commit_that_holds_them() {
    let warehouse = tempfile::tempdir().unwrap();
    let config = config(&warehouse, "lake.events");
    let sink = IcebergSink::new(&config, "orders.lake").unwrap();
    let (b1, m1) = batch(
        0,
        0,
        &[
            r#"{"id": 1, "region": "eu", "tags": ["a", "b"]}"#,
            r#"{"id": 2, "region": "us"}"#,
        ],
    );
    let (b2, m2) = batch(0, 2, &[r#"{"id": 3, "region": "eu", "unknown": 1}"#]);
    let (b3, m3) = batch(1, 0, &[]);
    let c1 = sink.queue(&b1, &m1).await.unwrap();
    let c2 = sink.queue(&b2, &m2).await.unwrap();
    let c3 = sink.queue(&b3, &m3).await.unwrap();
    c1.await.unwrap();
    c2.await.unwrap();
    c3.await.unwrap();
    sink.flush().await;

    let got = rows(&config).await;
    assert_eq!(
        got,
        BTreeMap::from([
            (1, ("eu".to_string(), r#"["a","b"]"#.to_string())),
            (2, ("us".to_string(), String::new())),
            (3, ("eu".to_string(), String::new())),
        ])
    );
    // Partitioned by region, each commit names its batches.
    let settings = Settings::new(&config).unwrap();
    let catalog = settings.catalog().await.unwrap();
    let table = catalog.load_table(&settings.ident).await.unwrap();
    assert!(!table.metadata().default_partition_spec().is_unpartitioned());
    let mut snapshots: Vec<_> = table.metadata().snapshots().collect();
    snapshots.sort_by_key(|s| s.sequence_number());
    let named: Vec<String> = snapshots
        .iter()
        .filter_map(|s| {
            s.summary()
                .additional_properties
                .get(SUMMARY_BATCHES)
                .cloned()
        })
        .collect();
    assert_eq!(named.join(","), "p0-0-1,p0-2-2", "{named:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_that_does_not_fit_and_a_missing_table_stop_the_stream() {
    let warehouse = tempfile::tempdir().unwrap();
    let config = config(&warehouse, "lake.typed");
    let sink = IcebergSink::new(&config, "s").unwrap();
    let (b, m) = batch(0, 0, &[r#"{"id": 1, "region": "eu"}"#]);
    sink.write(&b, &m).await.unwrap();
    let (b, m) = batch(0, 1, &[r#"{"id": "one", "region": "eu"}"#]);
    let error = sink.write(&b, &m).await.err().unwrap();
    assert!(
        !error.retryable && error.message.contains("does not fit"),
        "{error:?}"
    );

    let mut missing = config.clone();
    missing["table"] = "lake.missing".into();
    missing["create_table"] = false.into();
    let sink = IcebergSink::new(&missing, "s").unwrap();
    let error = sink.write(&b, &m).await.err().unwrap();
    assert!(
        !error.retryable && error.message.contains("does not exist"),
        "{error:?}"
    );

    let mut by_day = config.clone();
    by_day["table"] = "lake.by_day".into();
    by_day["partition_by"] = serde_json::json!(["day(ts)"]);
    let sink = IcebergSink::new(&by_day, "s").unwrap();
    let (b, m) = batch(0, 0, &[r#"{"id": 1}"#]);
    let error = sink.write(&b, &m).await.err().unwrap();
    assert!(
        error
            .message
            .contains("the first messages have no ts; give its type under columns"),
        "{error:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn exactly_once_keeps_positions_with_the_rows_and_fences_a_lost_partition() {
    let warehouse = tempfile::tempdir().unwrap();
    let config = config(&warehouse, "lake.exact");
    let names = Arc::new(Names::default());
    let first = IcebergTransaction::new(&config, "orders").unwrap();
    first.name_positions_with(names.clone());
    // No table yet: nothing kept.
    assert_eq!(first.claim(&["t/0".to_string()]).unwrap(), vec![None]);
    let sink = first.sink();
    let (b, m) = batch(
        0,
        0,
        &[
            r#"{"id": 1, "region": "eu"}"#,
            r#"{"id": 2, "region": "eu"}"#,
        ],
    );
    sink.write(&b, &m).await.unwrap();
    let commit = |last| {
        vec![Commit {
            partition: PartitionId(0),
            epoch: AssignmentEpoch(1),
            position: Position::Offset(last),
        }]
    };
    first.commit(&commit(1)).await.unwrap();
    assert_eq!(rows(&config).await.len(), 2);
    assert_eq!(
        properties(&config)
            .await
            .get("mageml.stream.orders.position.t/0")
            .map(String::as_str),
        Some("2")
    );
    assert_eq!(
        names.committed.lock().unwrap().clone(),
        vec![("t/0".to_string(), 2)]
    );

    // Written but aborted: not in the table.
    let (b, m) = batch(0, 2, &[r#"{"id": 3, "region": "us"}"#]);
    sink.write(&b, &m).await.unwrap();
    first.abort().await;
    first.commit(&commit(1)).await.unwrap();
    assert_eq!(rows(&config).await.len(), 2);

    // A restart starts where the table says; the instance before it is fenced.
    let second = IcebergTransaction::new(&config, "orders").unwrap();
    second.name_positions_with(Arc::new(Names::default()));
    assert_eq!(second.claim(&["t/0".to_string()]).unwrap(), vec![Some(2)]);
    sink.write(&b, &m).await.unwrap();
    let error = first.commit(&commit(2)).await.err().unwrap();
    assert!(
        error.message.contains("now read by another instance"),
        "{error:?}"
    );
    assert_eq!(rows(&config).await.len(), 2);

    let sink = second.sink();
    sink.write(&b, &m).await.unwrap();
    second.commit(&commit(2)).await.unwrap();
    assert_eq!(
        rows(&config).await.keys().copied().collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        properties(&config)
            .await
            .get("mageml.stream.orders.position.t/0")
            .map(String::as_str),
        Some("3")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn old_snapshots_leave_the_metadata_but_the_newest_stay() {
    let warehouse = tempfile::tempdir().unwrap();
    let mut config = config(&warehouse, "lake.expiring");
    // Everything older than now goes, but for the newest 2, after every commit.
    config["expire_snapshots"] = serde_json::json!({"older_than": "0s", "keep": 2, "every": "0s"});
    let sink = IcebergSink::new(&config, "orders.lake").unwrap();
    for n in 0..5 {
        let message = format!(r#"{{"id": {n}, "region": "eu"}}"#);
        let (b, m) = batch(0, n, &[message.as_str()]);
        sink.write(&b, &m).await.unwrap();
        // Snapshot times are in milliseconds: the next commit is strictly newer.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    sink.flush().await;

    let settings = Settings::new(&config).unwrap();
    let catalog = settings.catalog().await.unwrap();
    let table = catalog.load_table(&settings.ident).await.unwrap();
    assert_eq!(table.metadata().snapshots().count(), 2);
    // The rows of the expired snapshots are still in the table.
    assert_eq!(rows(&config).await.len(), 5);
}

#[test]
fn expiry_settings_are_checked_and_exactly_once_refuses_them() {
    let warehouse = tempfile::tempdir().unwrap();
    let base = config(&warehouse, "lake.t");
    let with = |value: Value| {
        let mut c = base.clone();
        c["expire_snapshots"] = value;
        Settings::new(&c).map(|s| s.expire)
    };
    assert_eq!(
        with(serde_json::json!({"older_than": "1d"})).unwrap(),
        Some(table::Expire {
            older_than: std::time::Duration::from_hours(24),
            keep: 1,
            every: std::time::Duration::from_secs(600),
        })
    );
    for (bad, expected) in [
        (serde_json::json!({"keep": 3}), "older_than is required"),
        (serde_json::json!({"older_than": "soon"}), "such as 1d"),
        (
            serde_json::json!({"older_than": "1d", "keep": 0}),
            "1 or more",
        ),
        (
            serde_json::json!({"older_than": "1d", "keep_last": 3}),
            "unknown setting keep_last",
        ),
    ] {
        let error = with(bad).unwrap_err();
        assert!(error.message.contains(expected), "{error:?}");
    }
    let mut c = base.clone();
    c["expire_snapshots"] = serde_json::json!({"older_than": "1d"});
    assert!(
        IcebergTransaction::new(&c, "s")
            .err()
            .unwrap()
            .message
            .contains("at-least-once")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_values_and_unknown_fields_are_rescued() {
    let warehouse = tempfile::tempdir().unwrap();
    let mut config = config(&warehouse, "lake.rescued");
    config["rescued_data_column"] = "_rescued".into();
    let sink = IcebergSink::new(&config, "orders.rescued").unwrap();
    let (b1, m1) = batch(0, 0, &[r#"{"id": 1, "region": "eu", "n": 5}"#]);
    let (b2, m2) = batch(
        0,
        1,
        &[
            r#"{"id": 2, "region": "eu", "n": "five", "extra": [1]}"#,
            r#"{"id": 3, "region": "us", "n": 7}"#,
        ],
    );
    sink.queue(&b1, &m1).await.unwrap().await.unwrap();
    sink.queue(&b2, &m2).await.unwrap().await.unwrap();
    sink.flush().await;

    let settings = Settings::new(&config).unwrap();
    let catalog = settings.catalog().await.unwrap();
    let table = catalog.load_table(&settings.ident).await.unwrap();
    let batches: Vec<arrow_array::RecordBatch> = table
        .scan()
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut found = BTreeMap::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
        let n = b.column_by_name("n").unwrap().as_primitive::<Int64Type>();
        let rescued = b.column_by_name("_rescued").unwrap().as_string::<i32>();
        for i in 0..b.num_rows() {
            found.insert(
                ids.value(i),
                (
                    (!n.is_null(i)).then(|| n.value(i)),
                    (!rescued.is_null(i)).then(|| rescued.value(i).to_string()),
                ),
            );
        }
    }
    assert_eq!(found[&1], (Some(5), None));
    assert_eq!(found[&3], (Some(7), None));
    let (n, rescued) = &found[&2];
    assert_eq!(*n, None);
    let rescued: Value = serde_json::from_str(rescued.as_deref().unwrap()).unwrap();
    assert_eq!(rescued, serde_json::json!({"n": "five", "extra": [1]}));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_number_in_a_time_column_needs_its_unit() {
    let warehouse = tempfile::tempdir().unwrap();
    let mut config = config(&warehouse, "lake.timed");
    config["columns"] = serde_json::json!({"at": "timestamptz", "day": "date"});
    config["rescued_data_column"] = "_rescued".into();
    let (b, m) = batch(
        0,
        0,
        &[
            r#"{"id": 1, "region": "eu", "at": 1766700000123, "day": 1766700000123}"#,
            r#"{"id": 2, "region": "eu", "at": "2025-12-25T22:00:00.5Z", "day": "2025-12-25"}"#,
        ],
    );
    let mut plain = config.clone();
    plain.as_object_mut().unwrap().remove("rescued_data_column");
    plain["table"] = "lake.plain".into();
    let error = IcebergSink::new(&plain, "s")
        .unwrap()
        .write(&b, &m)
        .await
        .err()
        .unwrap();
    assert!(
        !error.retryable && error.message.contains("Set timestamp_unit"),
        "{error:?}"
    );
    // Rescued without a unit, stored with one.
    let sink = IcebergSink::new(&config, "s").unwrap();
    sink.write(&b, &m).await.unwrap();
    config["timestamp_unit"] = "ms".into();
    let sink = IcebergSink::new(&config, "s").unwrap();
    let (c, n) = batch(
        0,
        2,
        &[r#"{"id": 3, "region": "eu", "at": 1766700000123, "day": 1766700000123}"#],
    );
    sink.write(&c, &n).await.unwrap();

    let settings = Settings::new(&config).unwrap();
    let catalog = settings.catalog().await.unwrap();
    let table = catalog.load_table(&settings.ident).await.unwrap();
    let batches: Vec<arrow_array::RecordBatch> = table
        .scan()
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut found = BTreeMap::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
        let at = b
            .column_by_name("at")
            .unwrap()
            .as_primitive::<arrow_array::types::TimestampMicrosecondType>();
        let day = b
            .column_by_name("day")
            .unwrap()
            .as_primitive::<arrow_array::types::Date32Type>();
        let rescued = b.column_by_name("_rescued").unwrap().as_string::<i32>();
        for i in 0..b.num_rows() {
            found.insert(
                ids.value(i),
                (
                    (!at.is_null(i)).then(|| at.value(i)),
                    (!day.is_null(i)).then(|| day.value(i)),
                    rescued.is_null(i),
                ),
            );
        }
    }
    assert_eq!(found[&1], (None, None, false));
    assert_eq!(found[&2], (Some(1_766_700_000_500_000), Some(20_447), true));
    assert_eq!(found[&3], (Some(1_766_700_000_123_000), Some(20_447), true));
}

#[tokio::test(flavor = "multi_thread")]
async fn new_fields_become_columns_with_add_columns() {
    let warehouse = tempfile::tempdir().unwrap();
    let mut config = config(&warehouse, "lake.evolving");
    config["schema_evolution"] = "add_columns".into();
    let sink = IcebergSink::new(&config, "orders.evolving").unwrap();
    let (b1, m1) = batch(0, 0, &[r#"{"id": 1, "region": "eu"}"#]);
    let (b2, m2) = batch(
        0,
        1,
        &[r#"{"id": 2, "region": "eu", "units": 3, "note": "late", "gone": null}"#],
    );
    sink.queue(&b1, &m1).await.unwrap().await.unwrap();
    sink.queue(&b2, &m2).await.unwrap().await.unwrap();
    sink.flush().await;

    let settings = Settings::new(&config).unwrap();
    let catalog = settings.catalog().await.unwrap();
    let table = catalog.load_table(&settings.ident).await.unwrap();
    let names: Vec<String> = table
        .metadata()
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| f.name.clone())
        .collect();
    assert_eq!(names, ["id", "region", "units", "note"]);
    let batches: Vec<arrow_array::RecordBatch> = table
        .scan()
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut units = BTreeMap::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
        let u = b
            .column_by_name("units")
            .unwrap()
            .as_primitive::<Int64Type>();
        for i in 0..b.num_rows() {
            units.insert(ids.value(i), (!u.is_null(i)).then(|| u.value(i)));
        }
    }
    assert_eq!(units, BTreeMap::from([(1, None), (2, Some(3))]));
}
