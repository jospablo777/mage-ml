use super::*;

#[derive(Default)]
struct Recorder {
    writes: Vec<(u64, String, Vec<PyValue>)>,
    prepares: Vec<(String, u64)>,
    /// Each write's stream, unique constraints and conflict method.
    keys: Vec<(String, Vec<String>, Option<String>)>,
    /// Streams whose writes fail.
    failing: Vec<String>,
    /// Each write's columns and their Singer types, as `name:type|type`.
    columns: Vec<Vec<String>>,
    /// Each `ACTIVATE_VERSION` the destination asked the writer to apply.
    activations: Vec<(String, String)>,
}

impl Writer for Recorder {
    fn activate_version(
        &mut self,
        stream: &StreamSchema,
        version: &PyValue,
    ) -> Result<Option<u64>, SingerError> {
        self.activations
            .push((stream.name.clone(), version.dumps()));
        Ok(Some(0))
    }

    fn write(
        &mut self,
        stream: &StreamSchema,
        records: &dyn Records,
        prepare: bool,
        batch: u64,
    ) -> Result<u64, SingerError> {
        if prepare {
            self.prepares.push((stream.name.clone(), stream.generation));
        }
        self.keys.push((
            stream.name.clone(),
            stream.unique_constraints.clone(),
            stream.unique_conflict_method.clone(),
        ));
        self.columns.push(
            stream
                .schema
                .get("properties")
                .and_then(PyValue::as_dict)
                .unwrap_or_default()
                .iter()
                .filter(|(k, _)| k != INTERNAL_CREATED_AT && k != INTERNAL_UPDATED_AT)
                .map(|(k, v)| {
                    let types: Vec<String> = crate::schema::types_of(v.get("type"));
                    format!("{k}:{}", types.join("|"))
                })
                .collect(),
        );
        if self.failing.contains(&stream.name) {
            return Err(SingerError::Invalid(format!("{} failed", stream.name)));
        }
        let records: Vec<PyValue> = records.iter().collect::<Result<_, _>>()?;
        let count = records.len() as u64;
        // The internal columns are set; the fixture holds records without them.
        let stripped = records
            .into_iter()
            .map(|r| {
                assert!(
                    r.get(INTERNAL_CREATED_AT).is_some() && r.get(INTERNAL_UPDATED_AT).is_some()
                );
                PyValue::Dict(
                    r.as_dict()
                        .unwrap()
                        .iter()
                        .filter(|(k, _)| k != INTERNAL_CREATED_AT && k != INTERNAL_UPDATED_AT)
                        .cloned()
                        .collect(),
                )
            })
            .collect();
        self.writes.push((batch, stream.name.clone(), stripped));
        Ok(count)
    }
}

#[derive(Default)]
struct Collected {
    logs: Vec<(String, String, PyValue)>,
    states: Vec<PyValue>,
}

impl Output for Collected {
    fn log(&mut self, level: &str, message: &str, tags: PyValue) {
        self.logs.push((level.into(), message.into(), tags));
    }

    fn state(&mut self, state: &PyValue) -> Result<(), SingerError> {
        self.states.push(state.clone());
        Ok(())
    }
}

fn fixed_now() -> String {
    "2026-12-02 00:00:00.000000".into()
}

fn sorted(value: &serde_json::Value) -> String {
    PyValue::parse(&value.to_string()).unwrap().sorted_dumps()
}

/// Where the engine differs from the Python destination on purpose (the module's docs):
/// the golden scenario, which keeps what Python did, with what the engine does instead.
fn on_purpose(name: &str, scenario: &mut serde_json::Value) {
    use serde_json::json;
    match name {
        // A Singer tap's SCHEMA has no replication_method: written as INCREMENTAL. Python:
        // "Replication method None not supported."
        "no_replication_method" => {
            scenario["writes"] = json!([{"batch": 0, "stream": "s", "records": [{"id": 1}]}]);
            scenario["error"] = json!(null);
        }
        // A STATE that also names a stream with no messages is saved after the set. Python:
        // KeyError 'zz'.
        "state_names_unknown_stream" => {
            scenario["writes"] = json!([{"batch": 0, "stream": "a", "records": [{"id": 1}]}]);
            scenario["states"] = json!([{"bookmarks": {"a": {"id": 1}, "zz": {"x": 1}}}]);
            scenario["error"] = json!(null);
        }
        // A message of an unknown type is skipped, as singer-python reads it. Python failed.
        "unknown_type" => {
            scenario["error"] = json!(null);
        }
        // The state of a stream with no records in the set is saved. Python dropped it, so
        // the next run read from the bookmark before.
        "state_only" => {
            scenario["states"] = json!([{"bookmarks": {"s1": {"id": 9}}}]);
        }
        _ => {}
    }
}

#[test]
fn lines_are_handled_as_the_python_destination_handles_them() {
    let mut scenarios: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/golden/driver.json")).unwrap();
    for (name, scenario) in scenarios.as_object_mut().unwrap() {
        on_purpose(name, scenario);
        let scenario = &*scenario;
        let lines: Vec<&str> = scenario["lines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l.as_str().unwrap())
            .collect();
        let input = format!("{}\n", lines.join("\n"));
        let mut config = PyValue::parse(&scenario["config"].to_string()).unwrap();
        config.set(
            "maximum_batch_size_mb",
            PyValue::parse(&scenario["maximum_batch_size_mb"].to_string()).unwrap(),
        );
        let catalog = match &scenario["catalog"] {
            serde_json::Value::Null => None,
            other => Some(PyValue::parse(&other.to_string()).unwrap()),
        };
        let mut options = Options::from_config(&config, catalog);
        options.now = fixed_now;
        let mut writer = Recorder::default();
        let mut output = Collected::default();
        let result = Destination::new(options, &mut writer, &mut output).run(input.as_bytes());

        let want_writes = scenario["writes"].as_array().unwrap();
        assert_eq!(writer.writes.len(), want_writes.len(), "{name}: writes");
        for ((batch, stream, records), want) in writer.writes.iter().zip(want_writes) {
            assert_eq!(*batch, want["batch"].as_u64().unwrap(), "{name}: batch");
            assert_eq!(stream, want["stream"].as_str().unwrap(), "{name}: stream");
            let ours: Vec<String> = records.iter().map(PyValue::sorted_dumps).collect();
            let theirs: Vec<String> = want["records"]
                .as_array()
                .unwrap()
                .iter()
                .map(sorted)
                .collect();
            assert_eq!(ours, theirs, "{name}: records");
        }
        let ours: Vec<String> = output.states.iter().map(PyValue::sorted_dumps).collect();
        let theirs: Vec<String> = scenario["states"]
            .as_array()
            .unwrap()
            .iter()
            .map(sorted)
            .collect();
        assert_eq!(ours, theirs, "{name}: states");
        match scenario["error"].as_str() {
            None => assert!(result.is_ok(), "{name}: {result:?}"),
            Some(error) => assert!(result.is_err(), "{name}: Python failed with {error}"),
        }
    }
}

#[test]
fn records_are_counted_once_and_tables_prepared_per_schema() {
    let input = [
        r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"id": {"type": "integer"}}}, "replication_method": "FULL_TABLE"}"#,
        r#"{"type": "RECORD", "stream": "s", "record": {"id": 1}}"#,
        r#"{"type": "RECORD", "stream": "s", "record": {"id": 2}}"#,
    ]
    .join("\r\n");
    let mut options = Options::from_config(&PyValue::Dict(vec![]), None);
    options.now = fixed_now;
    let mut writer = Recorder::default();
    let mut output = Collected::default();
    Destination::new(options, &mut writer, &mut output)
        .run(input.as_bytes())
        .unwrap();
    assert_eq!(writer.prepares, [("s".to_string(), 1)]);
    let tagged: Vec<&str> = output
        .logs
        .iter()
        .filter(|(_, _, tags)| tags.get("records").is_some())
        .map(|(_, m, _)| m.as_str())
        .collect();
    assert_eq!(tagged, ["Process record data for stream s started."]);
    let inserted: Vec<&PyValue> = output
        .logs
        .iter()
        .filter_map(|(_, _, tags)| tags.get("records_inserted"))
        .collect();
    assert_eq!(inserted, [&PyValue::Int("2".into())]);
}

#[test]
fn a_schema_change_prepares_the_table_again_and_bad_input_is_named() {
    let schema = |extra: &str| {
        format!(
            r#"{{"type": "SCHEMA", "stream": "s", "schema": {{"properties": {{"id": {{"type": "integer"}}{extra}}}}}, "replication_method": "FULL_TABLE"}}"#
        )
    };
    let input = [
        schema(""),
        r#"{"type": "RECORD", "stream": "s", "record": {"id": 1}}"#.into(),
        schema(r#", "n": {"type": "string"}"#),
        r#"{"type": "RECORD", "stream": "s", "record": {"id": 2, "n": "x"}}"#.into(),
    ]
    .join("\n");
    let mut options = Options::from_config(
        &PyValue::parse(r#"{"maximum_batch_size_mb": 0.00001}"#).unwrap(),
        None,
    );
    options.now = fixed_now;
    let mut writer = Recorder::default();
    let mut output = Collected::default();
    Destination::new(options, &mut writer, &mut output)
        .run(input.as_bytes())
        .unwrap();
    // One batch per record: the second batch sees the new column and prepares again.
    assert_eq!(
        writer.prepares,
        [("s".to_string(), 1), ("s".to_string(), 2)]
    );

    let mut writer = Recorder::default();
    let mut output = Collected::default();
    let options = Options::from_config(&PyValue::Dict(vec![]), None);
    let error = Destination::new(options, &mut writer, &mut output)
        .run(&b"{\"type\": \"RECORD\", \"stream\": \"s\"}\n\xff\n"[..])
        .unwrap_err();
    assert!(error.to_string().contains("not UTF-8"), "{error}");
}

#[test]
fn utc_now_text_has_python_layout() {
    let now = utc_now_text();
    assert_eq!(now.len(), "2026-12-02 00:00:00.000000".len());
    assert_eq!(&now[4..5], "-");
    assert_eq!(&now[10..11], " ");
    assert_eq!(&now[19..20], ".");
}

/// Fails with a retryable error the first `failures` times, then writes.
struct Flaky {
    failures: u32,
    reconnects: u32,
    writes: u32,
}

impl Writer for Flaky {
    fn write(
        &mut self,
        _stream: &StreamSchema,
        records: &dyn Records,
        _prepare: bool,
        _batch: u64,
    ) -> Result<u64, SingerError> {
        self.writes += 1;
        if self.writes <= self.failures {
            return Err(SingerError::Retryable("connection reset by peer".into()));
        }
        Ok(records.len() as u64)
    }

    fn reconnect(&mut self) -> Result<(), SingerError> {
        self.reconnects += 1;
        Ok(())
    }
}

fn no_sleep(_: std::time::Duration) {}

fn one_record() -> String {
    [
        r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"id": {"type": "integer"}}}, "replication_method": "FULL_TABLE"}"#,
        r#"{"type": "RECORD", "stream": "s", "record": {"id": 1}}"#,
        r#"{"type": "STATE", "value": {"bookmarks": {"s": {"id": 1}}}}"#,
    ]
    .join("\n")
}

#[test]
fn a_retryable_failure_is_written_again_on_a_new_connection() {
    let mut options = Options::from_config(&PyValue::Dict(vec![]), None);
    options.now = fixed_now;
    options.sleep = no_sleep;
    options.retry = crate::RetryPolicy {
        retries: 3,
        first_wait: std::time::Duration::from_millis(10),
        max_wait: std::time::Duration::from_millis(40),
    };
    let mut writer = Flaky {
        failures: 2,
        reconnects: 0,
        writes: 0,
    };
    let mut output = Collected::default();
    Destination::new(options, &mut writer, &mut output)
        .run(one_record().as_bytes())
        .unwrap();
    assert_eq!((writer.writes, writer.reconnects), (3, 2));
    let warnings: Vec<&str> = output
        .logs
        .iter()
        .filter(|(level, _, _)| level == "WARNING")
        .map(|(_, m, _)| m.as_str())
        .collect();
    assert_eq!(warnings.len(), 2);
    assert!(warnings[0].contains("retry 1 of 3") && warnings[0].contains("connection reset"));
    // The state moves on once the batch is in.
    assert_eq!(output.states.len(), 1);
    assert!(
        output
            .logs
            .iter()
            .any(|(_, m, _)| m.contains("written after 2 retries"))
    );
    assert!(
        output
            .logs
            .iter()
            .all(|(level, _, _)| level != "EXCEPTION" && level != "ERROR")
    );
}

#[test]
fn retries_end_and_other_failures_are_not_retried() {
    let policy = crate::RetryPolicy {
        retries: 2,
        first_wait: std::time::Duration::from_millis(1),
        max_wait: std::time::Duration::from_millis(1),
    };
    let mut options = Options::from_config(&PyValue::Dict(vec![]), None);
    options.sleep = no_sleep;
    options.retry = policy;
    let mut writer = Flaky {
        failures: 10,
        reconnects: 0,
        writes: 0,
    };
    let mut output = Collected::default();
    let error = Destination::new(options, &mut writer, &mut output)
        .run(one_record().as_bytes())
        .unwrap_err();
    assert_eq!(writer.writes, 3);
    assert!(
        error.to_string().contains("still failing after 2 retries"),
        "{error}"
    );
    assert!(output.states.is_empty(), "no state without its rows");
    assert_eq!(policy.wait(1), std::time::Duration::from_millis(1));
    let doubling = crate::RetryPolicy {
        retries: 9,
        first_wait: std::time::Duration::from_secs(1),
        max_wait: std::time::Duration::from_secs(30),
    };
    let waits: Vec<u64> = (1..=7).map(|a| doubling.wait(a).as_secs()).collect();
    assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);
}

#[test]
fn a_fractional_batch_size_is_compared_as_python_compares_it() {
    // 0.1 MB is 104857.6 bytes: a batch of 104857 bytes is not full yet (I-692).
    let config = PyValue::parse(r#"{"maximum_batch_size_mb": 0.1}"#).unwrap();
    assert_eq!(
        Options::from_config(&config, None).maximum_batch_bytes,
        104_858
    );
    let whole = PyValue::parse(r#"{"maximum_batch_size_mb": 2}"#).unwrap();
    assert_eq!(
        Options::from_config(&whole, None).maximum_batch_bytes,
        2 * 1_048_576
    );
}

fn run_lines(lines: &[&str], writer: &mut Recorder) -> (Collected, Result<(), SingerError>) {
    let mut options = Options::from_config(&PyValue::Dict(vec![]), None);
    options.now = fixed_now;
    let mut output = Collected::default();
    let input = format!("{}\n", lines.join("\n"));
    let result = Destination::new(options, writer, &mut output).run(input.as_bytes());
    (output, result)
}

fn states_of(output: &Collected) -> Vec<String> {
    output.states.iter().map(PyValue::sorted_dumps).collect()
}

/// tap-postgres: bookmarks keyed by `tap_stream_id`, naming every stream, `currently_syncing`
/// in the value, and a SCHEMA without `replication_method` (`SINGER_GAPS` F1).
const TAP_SCHEMA: &str = r#"{"type": "SCHEMA", "stream": "orders", "schema": {"type": "object", "properties": {"order_id": {"type": ["integer"]}, "note": {"type": ["null", "string"]}}}, "key_properties": ["order_id"], "bookmark_properties": ["order_id"]}"#;

#[test]
fn a_taps_states_keyed_by_tap_stream_id_are_saved_after_the_set() {
    let mut writer = Recorder::default();
    let (output, result) = run_lines(
        &[
            r#"{"type": "STATE", "value": {"bookmarks": {"db-s-orders": {"version": 1}, "db-s-other": {}}, "currently_syncing": "db-s-orders"}}"#,
            TAP_SCHEMA,
            r#"{"type": "ACTIVATE_VERSION", "stream": "orders", "version": 1}"#,
            r#"{"type": "RECORD", "stream": "orders", "record": {"order_id": 1, "note": "a"}, "version": 1, "time_extracted": "2026-12-05T22:27:46.069666Z"}"#,
            r#"{"type": "STATE", "value": {"bookmarks": {"db-s-orders": {"version": 1, "replication_key_value": 1}, "db-s-other": {}}, "currently_syncing": null}}"#,
        ],
        &mut writer,
    );
    result.unwrap();
    assert_eq!(writer.writes.len(), 1);
    assert_eq!(
        states_of(&output),
        [
            r#"{"bookmarks": {"db-s-orders": {"replication_key_value": 1, "version": 1}, "db-s-other": {}}}"#
        ]
    );
    // Upserted on its key, as Singer targets do.
    assert_eq!(
        writer.keys,
        [(
            "orders".to_string(),
            vec!["order_id".to_string()],
            Some("UPDATE".to_string())
        )]
    );
    assert!(output.logs.iter().any(|(_, m, _)| m
        == "Stream orders has no replication_method, as a Singer tap's SCHEMA: written as \
            INCREMENTAL, upserted on its key_properties (order_id)."));
}

#[test]
fn a_state_naming_no_written_stream_waits_for_every_stream_of_the_set() {
    // The tap's state covers both streams; one fails: saving it would skip the failed rows.
    let mut writer = Recorder {
        failing: vec!["b".into()],
        ..Recorder::default()
    };
    let schema = |name: &str| {
        format!(
            r#"{{"type": "SCHEMA", "stream": "{name}", "schema": {{"properties": {{"id": {{"type": ["integer"]}}}}}}, "replication_method": "INCREMENTAL"}}"#
        )
    };
    let (a, b) = (schema("a"), schema("b"));
    let (output, result) = run_lines(
        &[
            &a,
            &b,
            r#"{"type": "RECORD", "stream": "a", "record": {"id": 1}}"#,
            r#"{"type": "RECORD", "stream": "b", "record": {"id": 1}}"#,
            r#"{"type": "STATE", "value": {"bookmarks": {"tap-a": {"id": 1}, "tap-b": {"id": 1}}}}"#,
        ],
        &mut writer,
    );
    assert!(result.is_err());
    assert!(output.states.is_empty(), "{:?}", output.states);
}

#[test]
fn a_streams_own_state_wins_over_an_older_one_that_names_no_stream_yet() {
    let mut writer = Recorder::default();
    let (output, result) = run_lines(
        &[
            // Before the stream has any message: kept with the set, older.
            r#"{"type": "STATE", "value": {"bookmarks": {"s": {"id": 0}, "t": {"id": 5}}}}"#,
            r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"id": {"type": ["integer"]}}}, "replication_method": "INCREMENTAL"}"#,
            r#"{"type": "RECORD", "stream": "s", "record": {"id": 1}}"#,
            r#"{"type": "STATE", "value": {"bookmarks": {"s": {"id": 1}}}}"#,
        ],
        &mut writer,
    );
    result.unwrap();
    assert_eq!(
        states_of(&output),
        [r#"{"bookmarks": {"s": {"id": 1}, "t": {"id": 5}}}"#]
    );
}

#[test]
fn a_mage_streams_keys_are_as_it_sends_them() {
    // Mage's sources name the method; without unique_constraints they append.
    let mut writer = Recorder::default();
    let (_, result) = run_lines(
        &[
            r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"id": {"type": ["integer"]}}}, "key_properties": ["id"], "replication_method": "INCREMENTAL"}"#,
            r#"{"type": "RECORD", "stream": "s", "record": {"id": 1}}"#,
        ],
        &mut writer,
    );
    result.unwrap();
    assert_eq!(writer.keys, [("s".to_string(), vec![], None)]);
}

#[test]
fn a_taps_fields_its_schema_does_not_declare_become_columns() {
    // tap-mongodb: a bare object schema, then one with the typed fields only, the key
    // `_id` in neither; values that disagree become a string column.
    let mut writer = Recorder::default();
    let (output, result) = run_lines(
        &[
            r#"{"type": "SCHEMA", "stream": "events", "schema": {"type": "object"}, "key_properties": ["_id"]}"#,
            r#"{"type": "SCHEMA", "stream": "events", "schema": {"type": "object", "properties": {"at": {"anyOf": [{"type": "string", "format": "date-time"}, {}]}, "tags": {"anyOf": [{}]}}}, "key_properties": ["_id"]}"#,
            r#"{"type": "RECORD", "stream": "events", "record": {"_id": "65f0", "name": "Ana", "n": 1, "score": 1.5, "on": true, "at": null, "tags": ["x"], "doc": {"a": 1}, "mixed": 1}}"#,
            r#"{"type": "RECORD", "stream": "events", "record": {"_id": "65f1", "name": null, "n": 2.5, "score": NaN, "mixed": "text"}}"#,
        ],
        &mut writer,
    );
    result.unwrap();
    assert_eq!(
        writer.columns,
        [vec![
            "at:",
            "tags:",
            "_id:null|string",
            "name:null|string",
            "n:null|number",
            "score:null|number",
            "on:null|boolean",
            "doc:null|object",
            "mixed:null|string",
        ]]
    );
    assert_eq!(
        writer.keys,
        [(
            "events".to_string(),
            vec!["_id".to_string()],
            Some("UPDATE".to_string())
        )]
    );
    assert_eq!(writer.writes[0].2.len(), 2);
    let tap_logs = output
        .logs
        .iter()
        .filter(|(_, m, _)| m.contains("has no replication_method"))
        .count();
    assert_eq!(tap_logs, 1);
}

fn run_with_batch(
    lines: &[&str],
    maximum_batch_size_mb: f64,
    writer: &mut Recorder,
) -> (Collected, Result<(), SingerError>) {
    let config = PyValue::parse(&format!(
        r#"{{"maximum_batch_size_mb": {maximum_batch_size_mb}}}"#
    ))
    .unwrap();
    let mut options = Options::from_config(&config, None);
    options.now = fixed_now;
    let mut output = Collected::default();
    let input = format!("{}\n", lines.join("\n"));
    let result = Destination::new(options, writer, &mut output).run(input.as_bytes());
    (output, result)
}

const TAP_CUSTOMERS: &str = r#"{"type": "SCHEMA", "stream": "c", "schema": {"type": "object", "properties": {"id": {"type": ["integer"]}}}, "key_properties": ["id"]}"#;

#[test]
fn activate_version_removes_other_versions_once_rows_of_it_are_written() {
    // tap-postgres' FULL_TABLE sync: ACTIVATE_VERSION before its rows (the first sync
    // announces the version), the rows with their version, ACTIVATE_VERSION after them.
    let mut writer = Recorder::default();
    let (output, result) = run_lines(
        &[
            TAP_CUSTOMERS,
            r#"{"type": "ACTIVATE_VERSION", "stream": "c", "version": 7}"#,
            r#"{"type": "RECORD", "stream": "c", "record": {"id": 1}, "version": 7}"#,
            r#"{"type": "RECORD", "stream": "c", "record": {"id": 2}, "version": 7}"#,
            r#"{"type": "ACTIVATE_VERSION", "stream": "c", "version": 7}"#,
        ],
        &mut writer,
    );
    result.unwrap();
    assert_eq!(writer.activations, [("c".to_string(), "7".to_string())]);
    assert_eq!(
        writer.columns,
        [vec!["id:integer", "_mage_table_version:null|integer"]]
    );
    let versions: Vec<String> = writer.writes[0]
        .2
        .iter()
        .map(|r| r.get(INTERNAL_TABLE_VERSION).unwrap().dumps())
        .collect();
    assert_eq!(versions, ["7", "7"]);
    assert!(
        !output
            .logs
            .iter()
            .any(|(_, m, _)| m.contains("before any of its rows"))
    );
}

#[test]
fn activate_version_in_a_later_batch_and_before_any_row() {
    let mut writer = Recorder::default();
    // A batch of about one record: the ACTIVATE_VERSION comes in a set of its own.
    let (output, result) = run_with_batch(
        &[
            TAP_CUSTOMERS,
            r#"{"type": "ACTIVATE_VERSION", "stream": "c", "version": 8}"#,
            r#"{"type": "RECORD", "stream": "c", "record": {"id": 1}, "version": 9}"#,
            r#"{"type": "ACTIVATE_VERSION", "stream": "c", "version": 9}"#,
        ],
        0.00001,
        &mut writer,
    );
    result.unwrap();
    // 8 was announced before any of its rows: nothing removed for it.
    assert_eq!(writer.activations, [("c".to_string(), "9".to_string())]);
    assert!(output.logs.iter().any(|(_, m, _)| m
        == "ACTIVATE_VERSION 8 of stream c: nothing removed, before any of its rows were \
            written in this run."));
}

#[test]
fn activate_version_of_a_stream_without_versions_removes_nothing() {
    let mut writer = Recorder::default();
    let (output, result) = run_lines(
        &[
            r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"id": {"type": ["integer"]}}}, "replication_method": "FULL_TABLE"}"#,
            r#"{"type": "RECORD", "stream": "s", "record": {"id": 1}}"#,
            r#"{"type": "ACTIVATE_VERSION", "stream": "s", "version": 3}"#,
        ],
        &mut writer,
    );
    result.unwrap();
    assert!(writer.activations.is_empty());
    assert!(output.logs.iter().any(|(_, m, _)| m
        == "ACTIVATE_VERSION 3 of stream s: nothing removed, its rows carry no version."));
}

#[test]
fn a_batch_messages_records_are_written_and_other_unknown_types_are_skipped() {
    let mut writer = Recorder::default();
    let (output, result) = run_lines(
        &[
            TAP_CUSTOMERS,
            r#"{"type": "LOG_EVENT", "stream": "c"}"#,
            r#"{"type": "RECORD", "stream": "c", "record": {"id": 1}}"#,
        ],
        &mut writer,
    );
    result.unwrap();
    assert_eq!(writer.writes.len(), 1);
    assert!(
        output
            .logs
            .iter()
            .any(|(_, m, _)| m.starts_with("Unknown message type LOG_EVENT skipped"))
    );
    // singer-sdk's batch mode: the records of the files a BATCH names (A6, I-837).
    let file = std::env::temp_dir().join(format!("mage_c_{}.jsonl.gz", std::process::id()));
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut encoder, b"{\"id\": 7}\n{\"id\": 8}\n").unwrap();
    std::fs::write(&file, encoder.finish().unwrap()).unwrap();
    let mut writer = Recorder::default();
    let (_, result) = run_lines(
        &[
            TAP_CUSTOMERS,
            r#"{"type": "RECORD", "stream": "c", "record": {"id": 6}}"#,
            &format!(
                r#"{{"type": "BATCH", "stream": "c", "encoding": {{"format": "jsonl", "compression": "gzip"}}, "manifest": ["file://{}"]}}"#,
                file.display()
            ),
        ],
        &mut writer,
    );
    std::fs::remove_file(&file).unwrap();
    result.unwrap();
    let ids: Vec<String> = writer
        .writes
        .iter()
        .flat_map(|(_, _, records)| records.iter().map(|r| r.get("id").unwrap().dumps()))
        .collect();
    assert_eq!(ids, ["6", "7", "8"]);
}
