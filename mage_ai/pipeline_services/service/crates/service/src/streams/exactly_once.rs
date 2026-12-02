//! Exactly-once parts: a Kafka source whose sinks write through one transaction that commits
//! the source's positions with them (Kafka, PostgreSQL or Iceberg).

use super::*;

/// Exactly-once delivery: a Kafka source whose sinks, dead letters included, write through
/// one transaction that commits the source's positions with them, a Kafka one (I-36) or a
/// PostgreSQL one (EXACTLY_ONCE_POSTGRES.md).
#[cfg(feature = "kafka")]
pub(crate) fn exactly_once_parts(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    log: RunLog,
) -> Result<StreamParts, String> {
    use mage_service_core::manifest::ExactlyOnceTarget;

    let stream = pipeline.stream.as_ref().expect("a stream");
    match stream.exactly_once_target()? {
        ExactlyOnceTarget::Kafka => kafka_to_kafka_parts(service, pipeline, log),
        ExactlyOnceTarget::Postgres => kafka_to_postgres_parts(service, pipeline, log),
        #[cfg(feature = "iceberg")]
        ExactlyOnceTarget::Iceberg => kafka_to_iceberg_parts(service, pipeline, log),
        #[cfg(not(feature = "iceberg"))]
        ExactlyOnceTarget::Iceberg => Err(format!(
            "delivery: exactly_once into Iceberg: this service {}.",
            unavailable(ConnectorKind::Iceberg)
        )),
        #[cfg(feature = "delta")]
        ExactlyOnceTarget::Delta => kafka_to_delta_parts(service, pipeline, log),
        #[cfg(not(feature = "delta"))]
        ExactlyOnceTarget::Delta => Err(format!(
            "delivery: exactly_once into Delta: this service {}.",
            unavailable(ConnectorKind::Delta)
        )),
    }
}

/// Kafka sinks on the source's cluster write through one Kafka transaction that commits the
/// source's offsets (I-36).
#[cfg(feature = "kafka")]
fn kafka_to_kafka_parts(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    log: RunLog,
) -> Result<StreamParts, String> {
    let stream = pipeline.stream.as_ref().expect("a stream");
    let connectors: Vec<&Connector> = std::iter::once(&stream.source)
        .chain(&stream.sinks)
        .chain(stream.errors.dead_letter.as_ref())
        .collect();
    let cluster =
        mage_connector_kafka::cluster(&settings(service, &stream.source)).map_err(|e| e.message)?;
    for connector in &connectors[1..] {
        let other =
            mage_connector_kafka::cluster(&settings(service, connector)).map_err(|e| e.message)?;
        if other != cluster {
            return Err(format!(
                "delivery: exactly_once commits the source's offsets with the sinks' writes, \
                 so they must be on the source's cluster ({cluster}); {} writes to {other}.",
                connector.name
            ));
        }
    }
    let tap = tap_on();
    let transform = transform_session(service, pipeline, log, tap)?;
    let starts = from_savepoint(service, pipeline).map_err(|e| e.message)?;
    let source =
        kafka_source(pipeline, settings(service, &stream.source), starts).map_err(|e| e.message)?;
    // Stable per instance: a restart fences the producer it replaces.
    let instance = std::env::var("MAGE_SERVICE_INSTANCE_ID")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "single".to_string());
    let transaction = source
        .transaction(
            &settings(service, connectors[1]),
            &format!("mageml-{}-{}", pipeline.uuid, instance.trim()),
        )
        .map_err(|e| e.message)?;
    let (sinks, dead_letter) = sinks_through(service, stream, |s| transaction.sink(s))?;
    Ok(parts_of(
        pipeline,
        Box::new(source),
        sinks,
        dead_letter,
        transform,
        tap,
        Some(Arc::new(transaction)),
    ))
}

/// Exactly-once into a sink that keeps the source's positions: each partition starts where
/// the sink says, so a savepoint named by `start_from` would not apply.
#[cfg(feature = "kafka")]
pub(crate) fn without_savepoint(
    start_from: Option<&str>,
    into: &str,
    kept: &str,
) -> Result<(), String> {
    match start_from {
        Some(name) if !name.trim().is_empty() => Err(format!(
            "{} with exactly-once delivery into {into}: the partitions start where {kept}, so \
             a savepoint's offsets would not apply; start without it.",
            crate::savepoints::START_FROM
        )),
        _ => Ok(()),
    }
}

/// PostgreSQL sinks on one database write through one PostgreSQL transaction that keeps the
/// source's positions in `mageml_stream_positions`; the source starts each partition it is
/// assigned where that table says (EXACTLY_ONCE_POSTGRES.md).
#[cfg(feature = "kafka")]
fn kafka_to_postgres_parts(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    log: RunLog,
) -> Result<StreamParts, String> {
    let stream = pipeline.stream.as_ref().expect("a stream");
    let outputs: Vec<&Connector> = stream
        .sinks
        .iter()
        .chain(stream.errors.dead_letter.as_ref())
        .collect();
    let transaction = mage_connector_postgres::transaction::PgTransaction::new(
        &settings(service, outputs[0]),
        &pipeline.uuid,
    )
    .map_err(|e| e.message)?;
    for connector in &outputs[1..] {
        if !transaction
            .same_database(&settings(service, connector))
            .map_err(|e| e.message)?
        {
            return Err(format!(
                "delivery: exactly_once commits the rows of every sink in one PostgreSQL \
                 transaction, so they must write to one database as one user; {} writes \
                 elsewhere than {}.",
                connector.name, outputs[0].name
            ));
        }
    }
    without_savepoint(
        std::env::var(crate::savepoints::START_FROM).ok().as_deref(),
        "PostgreSQL",
        "mageml_stream_positions says",
    )?;
    let tap = tap_on();
    let transform = transform_session(service, pipeline, log, tap)?;
    let source = kafka_source(
        pipeline,
        settings(service, &stream.source),
        Some(transaction.clone() as Arc<dyn mage_stream_ports::StartPositions>),
    )
    .map_err(|e| e.message)?;
    transaction.name_positions_with(source.position_names());
    let (sinks, dead_letter) = sinks_through(service, stream, |s| transaction.sink(s))?;
    Ok(parts_of(
        pipeline,
        Box::new(source),
        sinks,
        dead_letter,
        transform,
        tap,
        Some(transaction as Arc<dyn mage_stream_ports::Transaction>),
    ))
}

/// One Iceberg sink whose commits keep the source's positions as table properties; the
/// source starts each partition it is assigned where the table says (ADR-0042).
#[cfg(all(feature = "kafka", feature = "iceberg"))]
fn kafka_to_iceberg_parts(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    log: RunLog,
) -> Result<StreamParts, String> {
    let stream = pipeline.stream.as_ref().expect("a stream");
    let transaction = mage_connector_iceberg::transaction::IcebergTransaction::new(
        &settings(service, &stream.sinks[0]),
        &pipeline.uuid,
    )
    .map_err(|e| e.message)?;
    without_savepoint(
        std::env::var(crate::savepoints::START_FROM).ok().as_deref(),
        "Iceberg",
        "the table's properties say",
    )?;
    let tap = tap_on();
    let transform = transform_session(service, pipeline, log, tap)?;
    let source = kafka_source(
        pipeline,
        settings(service, &stream.source),
        Some(transaction.clone() as Arc<dyn mage_stream_ports::StartPositions>),
    )
    .map_err(|e| e.message)?;
    transaction.name_positions_with(source.position_names());
    let sink = Arc::new(transaction.sink()) as Arc<dyn Sink>;
    Ok(parts_of(
        pipeline,
        Box::new(source),
        vec![(sink, stream.sinks[0].after.clone())],
        None,
        transform,
        tap,
        Some(transaction as Arc<dyn mage_stream_ports::Transaction>),
    ))
}

/// One Delta sink whose commits keep the source's positions as application transactions
/// in the table's log; the source starts each partition it is assigned where the log says.
#[cfg(all(feature = "kafka", feature = "delta"))]
fn kafka_to_delta_parts(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    log: RunLog,
) -> Result<StreamParts, String> {
    let stream = pipeline.stream.as_ref().expect("a stream");
    let transaction = mage_connector_delta::transaction::DeltaTransaction::new(
        &settings(service, &stream.sinks[0]),
        &pipeline.uuid,
    )
    .map_err(|e| e.message)?;
    without_savepoint(
        std::env::var(crate::savepoints::START_FROM).ok().as_deref(),
        "Delta",
        "the table's log says",
    )?;
    let tap = tap_on();
    let transform = transform_session(service, pipeline, log, tap)?;
    let source = kafka_source(
        pipeline,
        settings(service, &stream.source),
        Some(transaction.clone() as Arc<dyn mage_stream_ports::StartPositions>),
    )
    .map_err(|e| e.message)?;
    transaction.name_positions_with(source.position_names());
    let sink = Arc::new(transaction.sink()) as Arc<dyn Sink>;
    Ok(parts_of(
        pipeline,
        Box::new(source),
        vec![(sink, stream.sinks[0].after.clone())],
        None,
        transform,
        tap,
        Some(transaction as Arc<dyn mage_stream_ports::Transaction>),
    ))
}

#[cfg(not(feature = "kafka"))]
pub(crate) fn exactly_once_parts(
    _service: &Arc<Service>,
    _pipeline: &Pipeline,
    _log: RunLog,
) -> Result<StreamParts, String> {
    Err("delivery: exactly_once needs the engine built with Kafka (the kafka feature).".into())
}
