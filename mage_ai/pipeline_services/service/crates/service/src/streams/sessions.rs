//! The transform session of a stream: one per run of blocks in a language (Python, R, Rust,
//! SQL), chained.

use super::{
    Arc, BTreeSet, Block, Connector, ConnectorKind, Language, MessageShape, Pipeline,
    PythonStreamSession, RunLog, Service, TransformSession, Value, io_config,
};
use tokio_util::sync::CancellationToken;

/// The session that runs a stream's blocks: one Python or Rust session when they are all in
/// one language; for a chain that mixes them, one session per run of blocks in a language,
/// each taking the messages of the run before it. With `tap` (development runs), every
/// block's output comes back for the editor's tap, not only those a sink follows: a block in
/// the middle of a run was not tapped (I-186).
pub(crate) fn transform_session(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    log: RunLog,
    tap: bool,
    cancel: &CancellationToken,
) -> Result<Option<Box<dyn TransformSession>>, String> {
    let stream = pipeline.stream.as_ref().expect("a stream");
    if pipeline.blocks.is_empty() {
        return Ok(None);
    }
    let order: Vec<Block> = pipeline
        .topological_order()
        .ok_or("the stream's blocks have a cycle")?
        .into_iter()
        .cloned()
        .collect();
    if let Some(block) = order.iter().find(|b| {
        !matches!(
            b.language,
            Language::Python
                | Language::Rust
                | Language::R
                | Language::Sql
                | Language::Window
                | Language::Lookup
                | Language::Pattern
        )
    }) {
        return Err(format!(
            "stream block {} is in {:?}; stream blocks run in Python, Rust, R or SQL, or are \
             windows, lookups or patterns",
            block.uuid, block.language
        ));
    }
    let wanted: BTreeSet<String> = if tap {
        order.iter().map(|b| b.uuid.clone()).collect()
    } else {
        stream
            .sinks
            .iter()
            .filter_map(|s| s.after.clone())
            .collect()
    };
    let dead_letters = stream.errors.dead_letter.is_some();
    let source_shape = source_shape(&stream.source);
    let regions = regions(&order);
    let session = |blocks: &[Block], outputs: Vec<String>, first: bool, log: RunLog| {
        region_session(
            service,
            pipeline,
            blocks,
            outputs,
            first && dead_letters,
            if first {
                source_shape
            } else {
                MessageShape::Values
            },
            log,
            cancel.clone(),
        )
    };
    if regions.len() == 1 {
        return session(&order, wanted.into_iter().collect(), true, log).map(Some);
    }
    // Mixed languages or workers: one chain, each block reading the one before.
    for (position, block) in order.iter().enumerate() {
        let expected: Vec<&str> = order[..position]
            .last()
            .map(|b| vec![b.uuid.as_str()])
            .unwrap_or_default();
        if block
            .upstream
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            != expected
        {
            return Err(format!(
                "stream block {} does not read the block before it; a stream that mixes \
                 languages or Python workers runs its blocks as one chain",
                block.uuid
            ));
        }
    }
    let mut chained = Vec::with_capacity(regions.len());
    for (index, mut blocks) in regions.into_iter().enumerate() {
        let last = blocks.last().expect("a block").uuid.clone();
        let mut outputs: Vec<String> = blocks
            .iter()
            .filter(|b| wanted.contains(&b.uuid))
            .map(|b| b.uuid.clone())
            .collect();
        if !outputs.contains(&last) {
            outputs.push(last.clone());
        }
        // The run's first block takes the run's input, not a block of another session.
        blocks[0].upstream.clear();
        chained.push((session(&blocks, outputs, index == 0, log.clone())?, last));
    }
    let broadcast = service
        .broadcast(&pipeline.uuid)
        .map_err(|e| format!("its broadcast values: {e}"))?;
    Ok(Some(Box::new(crate::stream_chain::ChainedSession::new(
        chained,
        wanted,
        Some(broadcast),
    ))))
}

/// The stream's blocks in runs of one session each: each window and lookup block is a
/// session of its own, Python blocks split where their Python worker changes (each worker is a pool of its
/// own interpreter), and R and Rust blocks where their environment does (each environment
/// is a program of its own).
pub(crate) fn regions(order: &[Block]) -> Vec<Vec<Block>> {
    let mut regions: Vec<Vec<Block>> = Vec::new();
    for block in order.iter().cloned() {
        match regions.last_mut() {
            Some(region)
                if region[0].language == block.language
                    && !matches!(
                        block.language,
                        Language::Window | Language::Lookup | Language::Pattern | Language::Sql
                    )
                    && region[0].python_worker == block.python_worker
                    && region[0].language_environment() == block.language_environment() =>
            {
                region.push(block);
            }
            _ => regions.push(vec![block]),
        }
    }
    regions
}

/// How the source's messages reach the first blocks, as Mage hands them over.
pub(crate) fn source_shape(source: &Connector) -> MessageShape {
    let raw = source
        .config
        .get("serde_config")
        .and_then(|serde| serde.get("serialization_method"))
        .and_then(Value::as_str)
        .is_some_and(|method| method.eq_ignore_ascii_case("RAW_VALUE"));
    if source.kind == ConnectorKind::Rabbitmq {
        MessageShape::RabbitmqPayload
    } else if (raw && source.kind == ConnectorKind::Sqs) || source.kind == ConnectorKind::Activemq {
        // Mage's SQS source hands RAW_VALUE bodies over as text, its ActiveMQ source every
        // body.
        MessageShape::RawText
    } else if source.config.contains_key("event_hubs_connection_string") {
        MessageShape::EventHubsData
    } else if raw {
        MessageShape::RawBytes
    } else {
        MessageShape::Values
    }
}

#[allow(clippy::too_many_arguments)]
fn region_session(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    blocks: &[Block],
    outputs: Vec<String>,
    isolate: bool,
    shape: MessageShape,
    log: RunLog,
    // Not a child of `stream_stop`: a stream asked to stop still finishes the batches in
    // flight, up to its shutdown deadline. Cancelled with the request, they counted as
    // crashes and, after their retries, went to the dead-letter sink.
    cancel: CancellationToken,
) -> Result<Box<dyn TransformSession>, String> {
    // Where blocks with keyed state keep it, and whether positions stay the same across
    // restarts (offsets and log positions do; queue tags do not).
    let state_dir = service.state_files(&pipeline.uuid);
    let stable_positions = matches!(
        pipeline.stream.as_ref().map(|s| s.source.kind),
        Some(ConnectorKind::Kafka | ConnectorKind::Postgres)
    );
    let block = &blocks[0];
    match block.language {
        Language::Window => return window_session(pipeline, block, &state_dir, stable_positions),
        Language::Pattern => {
            return pattern_session(pipeline, block, &state_dir, stable_positions);
        }
        Language::Lookup => return lookup_session(service, block, log),
        _ => {}
    }
    let register = |views: Vec<(String, String, crate::keyed_state::StateView)>| {
        let mut registry = service
            .stream_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (block, field, view) in views {
            registry.insert((pipeline.uuid.clone(), block), (field, view));
        }
    };
    let broadcast = service
        .broadcast(&pipeline.uuid)
        .map_err(|e| format!("its broadcast values: {e}"))?;
    if block.language == Language::Sql {
        return sql_session(service, block, broadcast, &log);
    }
    if matches!(block.language, Language::Rust | Language::R) {
        let session = crate::stream_rust::RustStreamSession::new(
            service.clone(),
            pipeline,
            blocks,
            crate::stream_rust::RustSessionOptions {
                outputs,
                log,
                cancel,
                isolate,
                pool: service.python.clone(),
                state_dir,
                stable_positions,
                time: pipeline.stream.as_ref().and_then(|s| s.time.clone()),
                broadcast,
            },
        )?;
        register(session.state_views());
        return Ok(Box::new(session));
    }
    let pool = service
        .python_for(block)
        .cloned()
        .ok_or_else(|| match &block.python_worker {
            Some(alias) => format!("the service has no Python worker {alias}"),
            None => "the stream has Python blocks but the service has no Python worker".into(),
        })?;
    let session = PythonStreamSession::new(
        pool,
        &service.project_dir(),
        pipeline,
        blocks,
        crate::stream_python::SessionOptions {
            outputs,
            log,
            cancel,
            // Messages that fail on their own go to the dead-letter sink when there is one.
            isolate,
            shape,
            state_dir,
            stable_positions,
            time: pipeline.stream.as_ref().and_then(|s| s.time.clone()),
            broadcast,
        },
    );
    register(session.state_views());
    Ok(Box::new(session))
}

/// A variable a connection's `env_var` references, as blocks see it: the service's block
/// environment first, then its own.
fn env_value(service: &Service, name: &str) -> Option<String> {
    service
        .extra_env
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.clone())
        .or_else(|| std::env::var(name).ok())
}

fn window_session(
    pipeline: &Pipeline,
    block: &Block,
    state_dir: &crate::state_files::StateFiles,
    stable_positions: bool,
) -> Result<Box<dyn TransformSession>, String> {
    let spec: mage_stream_core::window::WindowSpec =
        serde_json::from_value(block.window.clone().unwrap_or(Value::Null))
            .map_err(|e| format!("window block {}: {e}", block.uuid))?;
    let stream = pipeline.stream.as_ref().expect("a stream");
    let dir = state_dir.child(&crate::executor::sanitize(&block.uuid));
    Ok(Box::new(
        crate::stream_window::WindowSession::new(
            &block.uuid,
            spec,
            stream.time.clone(),
            dir,
            stable_positions,
        )
        .map_err(|e| format!("window block {}: {e}", block.uuid))?
        .exactly_once(crate::stream_python::exactly_once(pipeline)),
    ))
}

fn pattern_session(
    pipeline: &Pipeline,
    block: &Block,
    state_dir: &crate::state_files::StateFiles,
    stable_positions: bool,
) -> Result<Box<dyn TransformSession>, String> {
    let named = |e: String| format!("pattern block {}: {e}", block.uuid);
    let spec: mage_stream_core::pattern::PatternSpec =
        serde_json::from_value(block.pattern.clone().unwrap_or(Value::Null))
            .map_err(|e| named(e.to_string()))?;
    let stream = pipeline.stream.as_ref().expect("a stream");
    let dir = state_dir.child(&crate::executor::sanitize(&block.uuid));
    Ok(Box::new(
        crate::stream_pattern::PatternSession::new(
            &block.uuid,
            spec,
            stream.time.clone(),
            dir,
            stable_positions,
        )
        .map_err(named)?
        .exactly_once(crate::stream_python::exactly_once(pipeline)),
    ))
}

fn lookup_session(
    service: &Arc<Service>,
    block: &Block,
    log: RunLog,
) -> Result<Box<dyn TransformSession>, String> {
    let named = |e: String| format!("lookup block {}: {e}", block.uuid);
    let mut spec: crate::stream_lookup::LookupSpec =
        serde_json::from_value(block.lookup.clone().unwrap_or(Value::Null))
            .map_err(|e| named(e.to_string()))?;
    // The connection's env_var references, filled in as a connector's are.
    spec.connection = io_config::render(&spec.connection, &|name: &str| env_value(service, name));
    let fetch = match &spec.history {
        Some(table) => mage_connector_postgres::lookup::PgLookup::history(
            &spec.connection,
            table,
            &spec.match_column,
        ),
        None => mage_connector_postgres::lookup::PgLookup::new(
            &spec.connection,
            &spec.query,
            &spec.match_column,
        ),
    }
    .map_err(|e| named(e.message))?;
    Ok(Box::new(
        crate::stream_lookup::LookupSession::new(&block.uuid, spec, Box::new(fetch), Some(log))
            .map_err(named)?,
    ))
}

#[cfg_attr(
    not(feature = "sql"),
    allow(
        clippy::needless_pass_by_value,
        clippy::unnecessary_wraps,
        reason = "without the sql feature the block is only refused"
    )
)]
fn sql_session(
    service: &Arc<Service>,
    block: &Block,
    broadcast: Arc<crate::broadcast::Broadcast>,
    log: &RunLog,
) -> Result<Box<dyn TransformSession>, String> {
    let file = service.project_dir().join(&block.file);
    let text = std::fs::read_to_string(&file)
        .map_err(|e| format!("SQL block {}: reading {}: {e}", block.uuid, file.display()))?;
    #[cfg(feature = "sql")]
    {
        let named = |e: String| format!("SQL block {}: {e}", block.uuid);
        let mut session = crate::stream_sql::SqlSession::new(
            &block.uuid,
            &text,
            broadcast,
            crate::stream_sql::columns_of(&block.configuration).map_err(named)?,
        )
        .map_err(named)?;
        if let Some(joins) = &block.joins {
            // Temporal joins: each table a history lookup, its connection's env_var
            // references filled in as a lookup block's are.
            let spec: crate::stream_lookup::JoinsSpec =
                serde_json::from_value(joins.clone()).map_err(|e| named(e.to_string()))?;
            spec.check().map_err(named)?;
            let mut tables = Vec::with_capacity(spec.tables.len());
            for table in spec.tables {
                let mut lookup_spec = table.lookup;
                lookup_spec.connection =
                    io_config::render(&lookup_spec.connection, &|name: &str| {
                        env_value(service, name)
                    });
                // A history, or a plain table read as of PROCTIME().
                let fetch = mage_connector_postgres::lookup::PgLookup::history_or_table(
                    &lookup_spec.connection,
                    lookup_spec.history.as_deref().unwrap_or_default(),
                    &lookup_spec.match_column,
                )
                .map_err(|e| named(e.message))?;
                let session = crate::stream_lookup::LookupSession::new(
                    &block.uuid,
                    lookup_spec,
                    Box::new(fetch),
                    Some(log.clone()),
                )
                .map_err(named)?;
                tables.push(crate::stream_sql::Join::new(&table.name, session));
            }
            session = session.with_joins(&spec.query, tables).map_err(named)?;
        }
        Ok(Box::new(session))
    }
    #[cfg(not(feature = "sql"))]
    {
        let _ = (broadcast, log);
        Err(format!(
            "SQL block {}: this engine is built without SQL stream blocks (the sql feature); \
             an export with a SQL stream block builds it with them ({} characters of SQL)",
            block.uuid,
            text.len()
        ))
    }
}
