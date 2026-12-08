//! The Amplitude Singer destination (ADR-0050): what `destinations/amplitude` sent, through
//! the engine's Singer driver ([`mage_singer::destination`]) and the Amplitude sink's events
//! and requests ([`crate::AmplitudeSink`]).
//!
//! Settings: `api_key`, `region` (US or EU), `host` (another endpoint), `min_id_length`, and
//! `streams`, how each stream is sent: `event_type` (else the stream's `event_type` column),
//! `user_id`, `device_id`, `time` and `insert_id` naming columns, or `user_properties: true`
//! to set each row's user properties. The README's `event_types` ({stream: event name}) and
//! `user_property_streams` ([stream]) are taken too. A stream with neither is refused before anything is
//! sent. Each event's `insert_id` is a hash of the stream's key properties (or unique
//! constraints), else of the event: a sync run again adds nothing within Amplitude's 7 days
//! of deduplication.

use std::collections::HashMap;

use mage_singer::destination::{Records, StreamSchema, Writer};
use mage_singer::{PyValue, SingerError};
use serde_json::{Map, Value, json};
use tokio::runtime::Handle;

use crate::AmplitudeSink;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "used as map_err(singer_error)"
)]
fn singer_error(e: mage_stream_ports::ConnectorError) -> SingerError {
    let message = e.message.replace("Amplitude sink: ", "");
    if e.retryable {
        SingerError::Retryable(message)
    } else {
        SingerError::Invalid(message)
    }
}

pub struct SingerAmplitude {
    handle: Handle,
    config: Value,
    /// Each stream's sink, made on its first batch.
    sinks: HashMap<String, AmplitudeSink>,
}

impl SingerAmplitude {
    pub fn connect(handle: Handle, config: &PyValue) -> Result<SingerAmplitude, SingerError> {
        let config: Value = serde_json::from_str(&config.dumps())
            .map_err(|e| invalid(format!("The config: {e}")))?;
        // env_var() of a variable that is not set renders as the text None (I-752).
        let unset: Vec<&str> = ["api_key", "secret_key"]
            .into_iter()
            .filter(|key| config.get(*key).and_then(Value::as_str) == Some("None"))
            .collect();
        if !unset.is_empty() {
            return Err(invalid(format!(
                "Amplitude {} rendered as None: the environment variable or secret it reads \
                 is not set where MageML runs.",
                unset.join(" and ")
            )));
        }
        if config
            .get("api_key")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
        {
            return Err(invalid(
                "The Amplitude destination needs api_key in its config: Amplitude > Settings \
                 > Projects > your project > General.",
            ));
        }
        Ok(SingerAmplitude {
            handle,
            config,
            sinks: HashMap::new(),
        })
    }

    /// The sink's settings for a stream: the API key, region and host (a host given in the
    /// settings is the user's, so private addresses are allowed), and how the stream is sent.
    fn sink_config(&self, extra: Map<String, Value>) -> Value {
        let mut config = json!({
            "api_key": self.config.get("api_key").cloned().unwrap_or(Value::Null),
            "region": self.config.get("region").cloned().filter(|r| !r.is_null())
                .unwrap_or(Value::String("US".into())),
        });
        if let Some(host) = self
            .config
            .get("host")
            .and_then(Value::as_str)
            .filter(|h| !h.is_empty())
        {
            config["url"] = Value::String(host.to_string());
            config["allow_private"] = Value::Bool(true);
        }
        if let Some(length) = self.config.get("min_id_length").filter(|l| !l.is_null()) {
            config["min_id_length"] = length.clone();
        }
        for (key, value) in extra {
            config[key] = value;
        }
        config
    }

    /// `--test_connection`: the API key and region are Amplitude's (`check_api_key`).
    pub fn check(&self) -> Result<(), SingerError> {
        let sink =
            AmplitudeSink::new(&self.sink_config(Map::new()), "check").map_err(singer_error)?;
        self.handle
            .block_on(sink.check_api_key())
            .map_err(singer_error)
    }

    /// `stream_settings`: as user properties, or as events of which type.
    fn stream_settings(&self, stream: &StreamSchema) -> Result<Map<String, Value>, SingerError> {
        let mut settings = self
            .config
            .get("streams")
            .and_then(|s| s.get(&stream.name))
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        // The destination's README named two other settings: `event_types` ({stream: event
        // name}) and `user_property_streams` ([stream, ...]). `streams` wins where both
        // name the stream.
        if !settings.contains_key("event_type")
            && let Some(event_type) = self
                .config
                .get("event_types")
                .and_then(|e| e.get(&stream.name))
                .and_then(Value::as_str)
        {
            settings.insert("event_type".into(), Value::String(event_type.into()));
        }
        if !settings.contains_key("user_properties")
            && self
                .config
                .get("user_property_streams")
                .and_then(Value::as_array)
                .is_some_and(|names| names.iter().any(|n| n.as_str() == Some(&stream.name)))
        {
            settings.insert("user_properties".into(), Value::Bool(true));
        }
        let text = |field: &str| {
            settings
                .get(field)
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
        };
        let columns: Map<String, Value> = ["user_id", "device_id", "time", "insert_id"]
            .iter()
            .filter_map(|field| text(field).map(|c| (field.to_string(), Value::String(c))))
            .collect();
        let mut extra = Map::new();
        extra.insert("columns".into(), Value::Object(columns));
        let identify = settings
            .get("user_properties")
            .is_some_and(|v| v.as_bool().unwrap_or(!v.is_null()));
        if identify {
            extra.insert("user_properties".into(), Value::Bool(true));
            return Ok(extra);
        }
        let has_column = stream
            .schema
            .get("properties")
            .and_then(|p| p.get("event_type"))
            .is_some();
        match text("event_type") {
            Some(event_type) => {
                extra.insert("event_type".into(), Value::String(event_type));
            }
            None if has_column => {}
            None => {
                let name = &stream.name;
                return Err(invalid(format!(
                    "Stream {name} has no event_type column. Name its events in the settings \
                     (streams: {{{name}: {{event_type: Order Completed}}}}), or set its rows \
                     as user properties (streams: {{{name}: {{user_properties: true}}}})."
                )));
            }
        }
        let keys = if stream.key_properties.is_empty() {
            &stream.unique_constraints
        } else {
            &stream.key_properties
        };
        if !keys.is_empty() {
            extra.insert(
                "key_columns".into(),
                Value::Array(keys.iter().cloned().map(Value::String).collect()),
            );
        }
        Ok(extra)
    }
}

impl Writer for SingerAmplitude {
    fn write(
        &mut self,
        stream: &StreamSchema,
        records: &dyn Records,
        _prepare: bool,
        batch: u64,
    ) -> Result<u64, SingerError> {
        let extra = self.stream_settings(stream)?;
        let sink_config = self.sink_config(extra);
        let sink = if let Some(sink) = self.sinks.get(&stream.name) {
            sink
        } else {
            let sink = AmplitudeSink::new(&sink_config, &stream.name).map_err(singer_error)?;
            self.sinks.entry(stream.name.clone()).or_insert(sink)
        };
        // Every record becomes an event before anything is sent: a record that fails
        // (preparation, validation, a time that is not one) fails the batch with nothing sent.
        let mut events = Vec::with_capacity(records.len());
        for (index, record) in records.iter().enumerate() {
            let record = record?;
            let row: Map<String, Value> = serde_json::from_str(&record.dumps()).map_err(|e| {
                invalid(format!("Stream {}: record {}: {e}", stream.name, index + 1))
            })?;
            if let Some(event) = sink.event(row).map_err(|reason| {
                invalid(format!(
                    "Stream {}: record {}: {reason}",
                    stream.name,
                    index + 1
                ))
            })? {
                events.push(event);
            }
        }
        let key = format!("{}:{batch}", stream.name);
        // The driver logs each batch's count ("Export data completed.").
        let sent = self
            .handle
            .block_on(sink.upload(&events, &key))
            .map_err(singer_error)?;
        Ok(sent as u64)
    }

    fn needs_replication_method(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn connect(config: &str) -> Result<SingerAmplitude, SingerError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        SingerAmplitude::connect(runtime.handle().clone(), &PyValue::parse(config).unwrap())
    }

    #[test]
    fn a_key_that_rendered_as_none_says_so() {
        let error = connect(r#"{"api_key": "None"}"#).err().unwrap().to_string();
        assert!(
            error.contains("api_key rendered as None: the environment variable"),
            "{error}"
        );
        let error = connect(r#"{"api_key": "None", "secret_key": "None"}"#)
            .err()
            .unwrap()
            .to_string();
        assert!(
            error.contains("api_key and secret_key rendered as None"),
            "{error}"
        );
        let error = connect(r#"{"api_key": ""}"#).err().unwrap().to_string();
        assert!(error.contains("needs api_key"), "{error}");
        assert!(connect(r#"{"api_key": "key"}"#).is_ok());
    }

    #[test]
    fn the_readme_settings_name_events_and_user_property_streams() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let amplitude = SingerAmplitude::connect(
            runtime.handle().clone(),
            &PyValue::parse(
                r#"{"api_key": "k", "event_types": {"orders": "Order Completed",
                    "both": "From event_types"},
                    "user_property_streams": ["scores"],
                    "streams": {"both": {"event_type": "From streams"}}}"#,
            )
            .unwrap(),
        )
        .unwrap();
        let stream = |name: &str| {
            StreamSchema::new(
                name,
                PyValue::parse(r#"{"properties": {"user_id": {"type": "string"}}}"#).unwrap(),
                Vec::new(),
                None,
                0,
            )
        };
        let orders = amplitude.stream_settings(&stream("orders")).unwrap();
        assert_eq!(orders["event_type"], "Order Completed");
        let scores = amplitude.stream_settings(&stream("scores")).unwrap();
        assert_eq!(scores["user_properties"], true);
        // streams wins where both name the stream.
        let both = amplitude.stream_settings(&stream("both")).unwrap();
        assert_eq!(both["event_type"], "From streams");
        // Named nowhere and no event_type column: refused, saying how to name it.
        let error = amplitude.stream_settings(&stream("other")).unwrap_err();
        assert!(
            error.to_string().contains("no event_type column"),
            "{error}"
        );
    }
}
