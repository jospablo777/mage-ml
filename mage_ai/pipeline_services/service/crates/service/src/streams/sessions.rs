//! The transform session of a stream: one per run of blocks in a language (Python, R, Rust,
//! SQL), chained.

use super::{
    Arc, BTreeSet, Block, Connector, ConnectorKind, Language, MessageShape, Pipeline,
    PythonStreamSession, RunLog, Service, TransformSession, Value, io_config,
};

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

fn region_session(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    blocks: &[Block],
    outputs: Vec<String>,
    isolate: bool,
    shape: MessageShape,
    log: RunLog,
) -> Result<Box<dyn TransformSession>, String> {
    let cancel = service.stream_stop.child_token();
    // Where blocks with keyed state keep it, and whether positions stay the same across
    // restarts (offsets and log positions do; queue tags do not).
    let state_dir = service.state_files(&pipeline.uuid);
    let stable_positions = matches!(
        pipeline.stream.as_ref().map(|s| s.source.kind),
        Some(ConnectorKind::Kafka | ConnectorKind::Postgres)
    );
    if blocks[0].language == Language::Window {
        let block = &blocks[0];
        let spec: mage_stream_core::window::WindowSpec =
            serde_json::from_value(block.window.clone().unwrap_or(Value::Null))
                .map_err(|e| format!("window block {}: {e}", block.uuid))?;
        let stream = pipeline.stream.as_ref().expect("a stream");
        // Offsets and log positions stay the same across restarts; queue tags do not.
        let stable = matches!(
            stream.source.kind,
            ConnectorKind::Kafka | ConnectorKind::Postgres
        );
        let dir = state_dir.child(&crate::executor::sanitize(&block.uuid));
        return Ok(Box::new(
            crate::stream_window::WindowSession::new(
                &block.uuid,
                spec,
                stream.time.clone(),
                dir,
                stable,
            )
            .map_err(|e| format!("window block {}: {e}", block.uuid))?
            .exactly_once(crate::stream_python::exactly_once(pipeline)),
        ));
    }
    if blocks[0].language == Language::Pattern {
        let block = &blocks[0];
        let named = |e: String| format!("pattern block {}: {e}", block.uuid);
        let spec: mage_stream_core::pattern::PatternSpec =
            serde_json::from_value(block.pattern.clone().unwrap_or(Value::Null))
                .map_err(|e| named(e.to_string()))?;
        let stream = pipeline.stream.as_ref().expect("a stream");
        let dir = state_dir.child(&crate::executor::sanitize(&block.uuid));
        return Ok(Box::new(
            crate::stream_pattern::PatternSession::new(
                &block.uuid,
                spec,
                stream.time.clone(),
                dir,
                stable_positions,
            )
            .map_err(named)?
            .exactly_once(crate::stream_python::exactly_once(pipeline)),
        ));
    }
    if blocks[0].language == Language::Lookup {
        let block = &blocks[0];
        let named = |e: String| format!("lookup block {}: {e}", block.uuid);
        let mut spec: crate::stream_lookup::LookupSpec =
            serde_json::from_value(block.lookup.clone().unwrap_or(Value::Null))
                .map_err(|e| named(e.to_string()))?;
        // The connection's env_var references, filled in as a connector's are.
        let lookup = |name: &str| {
            service
                .extra_env
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
                .or_else(|| std::env::var(name).ok())
        };
        spec.connection = io_config::render(&spec.connection, &lookup);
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
        return Ok(Box::new(
            crate::stream_lookup::LookupSession::new(&block.uuid, spec, Box::new(fetch), Some(log))
                .map_err(named)?,
        ));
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
    if blocks[0].language == Language::Sql {
        let block = &blocks[0];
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
                let lookup = |name: &str| {
                    service
                        .extra_env
                        .iter()
                        .find(|(k, _)| k == name)
                        .map(|(_, v)| v.clone())
                        .or_else(|| std::env::var(name).ok())
                };
                let mut tables = Vec::with_capacity(spec.tables.len());
                for table in spec.tables {
                    let mut lookup_spec = table.lookup;
                    lookup_spec.connection = io_config::render(&lookup_spec.connection, &lookup);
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
            return Ok(Box::new(session));
        }
        #[cfg(not(feature = "sql"))]
        return Err(format!(
            "SQL block {}: this engine is built without SQL stream blocks (the sql feature); \
             an export with a SQL stream block builds it with them ({} characters of SQL)",
            block.uuid,
            text.len()
        ));
    }
    if matches!(blocks[0].language, Language::Rust | Language::R) {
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
    let pool =
        service
            .python_for(&blocks[0])
            .cloned()
            .ok_or_else(|| match &blocks[0].python_worker {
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
