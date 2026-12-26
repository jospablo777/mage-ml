//! Client settings: brokers, security (SASL, SSL, Event Hubs, Event Streams), the
//! librdkafka options a stream sets, the Avro decoder, and errors as connector errors.

use super::{ClientConfig, ConnectorError, KafkaError, RDKafkaErrorCode, Value, avro, protobuf};

/// Azure Event Hubs through its Kafka endpoint: the namespace's host on port 9093, signed
/// in with SASL PLAIN as `$ConnectionString` and the connection string as the password.
/// The connection string is read at run time: in the manifest it is an environment
/// reference, so its namespace is not known before.
pub(crate) fn event_hubs(
    client: &mut ClientConfig,
    connection: &str,
) -> Result<(), ConnectorError> {
    let endpoint = connection
        .split(';')
        .find_map(|part| part.trim().strip_prefix("Endpoint="))
        .ok_or_else(|| {
            ConnectorError::fatal(
                "Azure Event Hubs: the connection string has no Endpoint=sb://<namespace>... part.",
            )
        })?;
    let host = endpoint
        .trim_start_matches("sb://")
        .trim_end_matches('/')
        .split('/')
        .next()
        .filter(|host| !host.is_empty())
        .ok_or_else(|| ConnectorError::fatal("Azure Event Hubs: the Endpoint has no host."))?;
    client
        .set("bootstrap.servers", format!("{host}:9093"))
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanism", "PLAIN")
        .set("sasl.username", "$ConnectionString")
        .set("sasl.password", connection);
    Ok(())
}

/// IBM Event Streams from its service credentials JSON (a string, as the environment holds
/// it, or an object): the brokers of `kafka_brokers_sasl`, `SASL_SSL`, and PLAIN sign-in as
/// `token` with the API key.
pub(crate) fn event_streams(
    client: &mut ClientConfig,
    credentials: &Value,
) -> Result<(), ConnectorError> {
    let parsed;
    let credentials = match credentials {
        Value::String(text) => {
            parsed = serde_json::from_str::<Value>(text).map_err(|e| {
                ConnectorError::fatal(format!(
                    "IBM Event Streams: event_streams_credentials is not the service \
                     credentials JSON: {e}"
                ))
            })?;
            &parsed
        }
        other => other,
    };
    let brokers: Vec<String> = match &credentials["kafka_brokers_sasl"] {
        Value::Array(list) => list
            .iter()
            .filter_map(|b| b.as_str().map(String::from))
            .collect(),
        Value::String(text) => text.split(',').map(String::from).collect(),
        _ => Vec::new(),
    };
    if brokers.is_empty() {
        return Err(ConnectorError::fatal(
            "IBM Event Streams: the credentials have no kafka_brokers_sasl.",
        ));
    }
    let password = text(credentials, "password")
        .or_else(|| text(credentials, "api_key"))
        .ok_or_else(|| {
            ConnectorError::fatal("IBM Event Streams: the credentials have no api_key.")
        })?;
    client
        .set("bootstrap.servers", brokers.join(","))
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanism", "PLAIN")
        .set(
            "sasl.username",
            text(credentials, "user").unwrap_or_else(|| "token".into()),
        )
        .set("sasl.password", password);
    Ok(())
}

/// How a source turns a message's bytes into the JSON blocks get.
pub(crate) enum MessageDecoder {
    Avro(avro::AvroDecoder),
    Protobuf(protobuf::ProtobufDecoder),
}

impl MessageDecoder {
    pub(crate) fn decode(&mut self, payload: &[u8]) -> Result<Vec<u8>, String> {
        match self {
            MessageDecoder::Avro(decoder) => {
                decoder.decode(payload).map_err(|e| format!("Avro: {e}"))
            }
            MessageDecoder::Protobuf(decoder) => decoder
                .decode(payload)
                .map_err(|e| format!("Protobuf: {e}")),
        }
    }
}

/// Mage's `serde_config`: JSON (and text) as they are, Avro decoded with the schemas of a
/// schema registry, or Protobuf with the descriptor set the export took from the message's
/// class.
pub(crate) fn message_decoder(config: &Value) -> Result<Option<MessageDecoder>, ConnectorError> {
    let Some(serde) = config.get("serde_config") else {
        return Ok(None);
    };
    let method = text(serde, "serialization_method")
        .unwrap_or_else(|| "JSON".into())
        .to_uppercase();
    match method.as_str() {
        // RAW_VALUE: the bytes as they are; the stream hands them to blocks as bytes.
        "JSON" | "RAW_VALUE" => Ok(None),
        "AVRO" => Ok(Some(MessageDecoder::Avro(avro::AvroDecoder::new(
            avro::RegistryConfig {
                url: text(serde, "schema_registry_url").ok_or_else(|| {
                    ConnectorError::fatal("Kafka source: AVRO messages need schema_registry_url.")
                })?,
                username: text(serde, "schema_registry_username"),
                password: text(serde, "schema_registry_password"),
            },
        )))),
        "PROTOBUF" => {
            let (Some(set), Some(message)) =
                (text(serde, "descriptor_set"), text(serde, "message"))
            else {
                return Err(ConnectorError::fatal(
                    "Kafka source: PROTOBUF messages need descriptor_set (a base64 \
                     FileDescriptorSet) and message (its full name); the export writes both \
                     from schema_classpath.",
                ));
            };
            protobuf::ProtobufDecoder::new(&set, &message)
                .map(|decoder| Some(MessageDecoder::Protobuf(decoder)))
                .map_err(|e| ConnectorError::fatal(format!("Kafka source: PROTOBUF: {e}")))
        }
        other => Err(ConnectorError::fatal(format!(
            "Kafka source: {other} messages are not read by services; they read JSON, text, \
             raw bytes, Avro (with a schema registry) and Protobuf."
        ))),
    }
}

pub(crate) use mage_stream_ports::settings::text;

/// How long a client that knows no usable broker waits before it reads `bootstrap.servers`
/// again (librdkafka: 5 minutes). A broker in a controlled shutdown can answer metadata with
/// no brokers, and librdkafka then drops the brokers it knew: the client had none left, and
/// a stream stood still for 5 minutes after the broker was back (I-217).
pub(crate) const REBOOTSTRAP_AFTER: &str = "30000";

/// The longest wait between two attempts to connect to a broker (librdkafka: 10 seconds).
/// After a restart of its broker, a stream stood still until the wait it was in had passed.
pub(crate) const RECONNECT_WITHIN: &str = "1000";

/// The client properties shared by the source and the sink.
pub(crate) fn client_config(config: &Value) -> Result<ClientConfig, ConnectorError> {
    let mut client = ClientConfig::new();
    client.set(
        "metadata.recovery.rebootstrap.trigger.ms",
        REBOOTSTRAP_AFTER,
    );
    // librdkafka refuses a longest wait below the first one, which the settings may raise.
    if config.pointer("/librdkafka/reconnect.backoff.ms").is_none() {
        client.set("reconnect.backoff.max.ms", RECONNECT_WITHIN);
    }
    if let Some(connection) = text(config, "event_hubs_connection_string") {
        event_hubs(&mut client, &connection)?;
        return Ok(client);
    }
    if let Some(credentials) = config.get("event_streams_credentials") {
        event_streams(&mut client, credentials)?;
        apply_librdkafka(&mut client, config);
        return Ok(client);
    }
    let servers = text(config, "bootstrap_server")
        .or_else(|| text(config, "bootstrap_servers"))
        .ok_or_else(|| ConnectorError::fatal("Kafka settings need bootstrap_server."))?;
    client.set("bootstrap.servers", servers);
    if let Some(protocol) = text(config, "security_protocol") {
        client.set("security.protocol", protocol);
    }
    if let Some(sasl) = config.get("sasl_config") {
        if let Some(mechanism) = text(sasl, "mechanism") {
            client.set("sasl.mechanism", mechanism);
        }
        if let Some(username) = text(sasl, "username") {
            client.set("sasl.username", username);
        }
        if let Some(password) = text(sasl, "password") {
            client.set("sasl.password", password);
        }
    }
    if let Some(ssl) = config.get("ssl_config") {
        for (key, property) in [
            ("cafile", "ssl.ca.location"),
            ("certfile", "ssl.certificate.location"),
            ("keyfile", "ssl.key.location"),
            ("password", "ssl.key.password"),
        ] {
            if let Some(value) = text(ssl, key) {
                client.set(property, value);
            }
        }
        if let Some(check) = ssl.get("check_hostname").and_then(Value::as_bool) {
            client.set(
                "ssl.endpoint.identification.algorithm",
                if check { "https" } else { "none" },
            );
        }
    }
    apply_librdkafka(&mut client, config);
    Ok(client)
}

/// librdkafka properties set as they are (`librdkafka:` in the settings).
pub(crate) fn apply_librdkafka(client: &mut ClientConfig, config: &Value) {
    if let Some(extra) = config.get("librdkafka").and_then(Value::as_object) {
        for (key, value) in extra {
            let value = match value {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            client.set(key, value);
        }
    }
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "used as map_err(connector_error)"
)]
pub(crate) fn connector_error(error: KafkaError) -> ConnectorError {
    let retryable = !matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::MessageSizeTooLarge
                | RDKafkaErrorCode::InvalidRecord
                | RDKafkaErrorCode::TopicAuthorizationFailed
                | RDKafkaErrorCode::GroupAuthorizationFailed
                | RDKafkaErrorCode::SaslAuthenticationFailed
                | RDKafkaErrorCode::UnknownTopicOrPartition
                | RDKafkaErrorCode::InvalidConfig
        )
    );
    ConnectorError {
        message: format!("Kafka: {error}"),
        retryable,
    }
}
