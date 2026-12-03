use super::*;

#[derive(Default)]
struct Recorder {
    writes: Vec<(u64, String, Vec<PyValue>)>,
    prepares: Vec<(String, u64)>,
}

impl Writer for Recorder {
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

#[test]
fn lines_are_handled_as_the_python_destination_handles_them() {
    let scenarios: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/golden/driver.json")).unwrap();
    for (name, scenario) in scenarios.as_object().unwrap() {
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
