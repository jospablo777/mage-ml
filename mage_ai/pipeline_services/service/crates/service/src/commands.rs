//! Commands that do not serve: validate, info, env, savepoints, connection checks and the
//! ledger.

use super::{
    Common, ExitCode, Language, Ledger, LedgerCommand, MANIFEST_FILE, Manifest, PathBuf, Switch,
    TriggerKind, Value, executor, ledger, log, savepoints, scheduler, secrets, state_files,
    streams,
};

pub(crate) fn load_manifest(common: &Common) -> Result<Manifest, String> {
    let path = common.dir.join(MANIFEST_FILE);
    let text = std::fs::read_to_string(&path).map_err(|e| {
        format!(
            "Could not read {}: {e}. Set --dir or MAGE_SERVICE_DIR.",
            path.display()
        )
    })?;
    let manifest = Manifest::parse(&text).map_err(|e| e.0)?;
    let problems = manifest.validate(Some(&common.dir.join(&manifest.service.project)));
    if !problems.is_empty() {
        return Err(format!(
            "The service cannot start:\n  - {}",
            problems.join("\n  - ")
        ));
    }
    Ok(manifest)
}

pub(crate) fn validate(common: &Common) -> Result<(), String> {
    let manifest = load_manifest(common)?;
    for pipeline in &manifest.pipelines {
        // A build without a stream's connector or SQL can only refuse it when it starts:
        // refused here, a caller picks another engine (or Python) before anything runs.
        if let Some(stream) = &pipeline.stream {
            let connectors = std::iter::once((&stream.source, "source"))
                .chain(stream.sinks.iter().map(|s| (s, "sink")))
                .chain(
                    stream
                        .errors
                        .dead_letter
                        .iter()
                        .map(|s| (s, "dead letter sink")),
                );
            for (connector, role) in connectors {
                if !crate::streams::connectors::compiled(connector.kind) {
                    return Err(format!(
                        "Pipeline {}: this engine cannot run its {} {role} {}: {}.",
                        pipeline.uuid,
                        connector.kind.as_str(),
                        connector.name,
                        crate::streams::connectors::unavailable(connector.kind)
                    ));
                }
            }
            if !cfg!(feature = "sql")
                && let Some(block) = pipeline.blocks.iter().find(|b| b.language == Language::Sql)
            {
                return Err(format!(
                    "Pipeline {}: this engine cannot run its SQL block {}: it was built without \
                     stream SQL; build it with the sql feature.",
                    pipeline.uuid, block.uuid
                ));
            }
        }
        for trigger in &pipeline.triggers {
            if trigger.kind == TriggerKind::Time {
                scheduler::Schedule::new(pipeline, trigger).map_err(|e| e.to_string())?;
            }
        }
        for block in &pipeline.blocks {
            if let Some(binary) = &block.binary
                && !common.dir.join(binary).is_file()
            {
                return Err(format!(
                    "Pipeline {}: Rust block {} needs {binary}, which is not in the service.",
                    pipeline.uuid, block.uuid
                ));
            }
            // Window, pattern and SQL join settings are read when the stream starts; checked
            // here, the image build fails instead.
            let checked = match block.language {
                Language::Window => serde_json::from_value::<mage_stream_core::window::WindowSpec>(
                    block.window.clone().unwrap_or_default(),
                )
                .map_err(|e| e.to_string())
                .and_then(|spec| spec.check()),
                Language::Pattern => {
                    serde_json::from_value::<mage_stream_core::pattern::PatternSpec>(
                        block.pattern.clone().unwrap_or_default(),
                    )
                    .map_err(|e| e.to_string())
                    .and_then(|spec| spec.check())
                }
                Language::Sql => match &block.joins {
                    Some(joins) => {
                        serde_json::from_value::<crate::stream_lookup::JoinsSpec>(joins.clone())
                            .map_err(|e| e.to_string())
                            .and_then(|spec| spec.check())
                    }
                    None => Ok(()),
                },
                _ => Ok(()),
            };
            checked.map_err(|e| {
                format!(
                    "Pipeline {}: {} block {}: {e}",
                    pipeline.uuid,
                    block.language.as_str(),
                    block.uuid
                )
            })?;
        }
    }
    println!(
        "{}: {} pipeline(s), {} block(s); everything needed is in place.",
        manifest.service.name,
        manifest.pipelines.len(),
        manifest
            .pipelines
            .iter()
            .map(|p| p.blocks.len())
            .sum::<usize>()
    );
    Ok(())
}

pub(crate) fn info(common: &Common) -> Result<(), String> {
    let manifest = load_manifest(common)?;
    println!(
        "{}  (from project {}, exported {}, Mage {})",
        manifest.service.name,
        manifest.service.project,
        manifest.service.exported_at,
        manifest.service.mage_version
    );
    for pipeline in &manifest.pipelines {
        println!(
            "\n{}  max {} run(s) at once",
            pipeline.uuid, pipeline.max_concurrent_runs
        );
        if let Some(description) = &pipeline.description {
            println!("  {description}");
        }
        for block in pipeline.topological_order().unwrap_or_default() {
            let language = match block.language {
                Language::Python => "py",
                Language::Rust => "rs",
                Language::R => "r",
                Language::Sql => "sql",
                Language::Window => "window",
                Language::Lookup => "lookup",
                Language::Pattern => "pattern",
            };
            let upstream = if block.upstream.is_empty() {
                String::new()
            } else {
                format!("  <- {}", block.upstream.join(", "))
            };
            println!(
                "  {:<3} {:<14} {}{upstream}",
                language,
                block.block_type.as_str(),
                block.uuid
            );
        }
        for trigger in &pipeline.triggers {
            println!(
                "  trigger {}: {} {}{}",
                trigger.name,
                trigger.kind.as_str(),
                trigger.describe().unwrap_or_default(),
                if trigger.active { "" } else { " (inactive)" }
            );
        }
    }
    Ok(())
}

pub(crate) fn load_secrets(manifest: &Manifest) -> secrets::Secrets {
    let environment: std::collections::BTreeMap<String, String> = std::env::vars().collect();
    secrets::Secrets::load(manifest, &environment)
}

pub(crate) fn env_report(common: &Common) -> Result<ExitCode, String> {
    let manifest = load_manifest(common)?;
    let secrets = load_secrets(&manifest);
    if manifest.environment.is_empty() {
        println!("The exported code reads no environment variables.");
        return Ok(ExitCode::SUCCESS);
    }
    let width = manifest
        .environment
        .iter()
        .map(|v| v.name.len())
        .max()
        .unwrap_or(4)
        .max(4);
    println!(
        "{:<width$}  {:<9}  {:<8}  {:<6}  used by",
        "name", "status", "required", "secret"
    );
    let mut missing_required = false;
    for variable in &manifest.environment {
        let status = match secrets.source(&variable.name) {
            Some(secrets::Source::Environment) => "set",
            Some(secrets::Source::File) => "set (file)",
            Some(secrets::Source::Directory) => "set (dir)",
            Some(secrets::Source::Provider) => "set (provider)",
            None => {
                if variable.required {
                    missing_required = true;
                }
                "MISSING"
            }
        };
        println!(
            "{:<width$}  {:<9}  {:<8}  {:<6}  {}",
            variable.name,
            status,
            if variable.required { "yes" } else { "no" },
            if variable.secret || secrets::looks_secret(&variable.name) {
                "yes"
            } else {
                "no"
            },
            variable
                .used_by
                .iter()
                .cloned()
                .chain(variable.connectors.iter().map(|c| format!("connector {c}")))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    for problem in &secrets.problems {
        println!("problem: {problem}");
    }
    Ok(if missing_required || !secrets.problems.is_empty() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

/// Where the run history is: PostgreSQL with a ledger URL, else the data directory's file.
pub(crate) fn ledger_location(common: &Common, service: &str) -> Result<ledger::Location, String> {
    let Some(url) = &common.ledger_url else {
        return Ok(ledger::Location::Sqlite(data_dir(common).join("runs.db")));
    };
    let schema = &common.ledger_schema;
    let valid = schema.len() <= 63
        && schema.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && schema
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !valid {
        return Err(format!(
            "MAGE_SERVICE_LEDGER_SCHEMA {schema} is not a schema name: letters, digits and _, \
             at most 63, not starting with a digit."
        ));
    }
    Ok(ledger::Location::Postgres {
        url: url.clone(),
        schema: schema.clone(),
        service: service.to_string(),
    })
}

pub(crate) fn savepoint_command(
    common: &Common,
    name: &str,
    pipeline: Option<&str>,
) -> Result<ExitCode, String> {
    use mage_service_core::manifest::ConnectorKind;

    savepoints::check_name(name)?;
    let manifest = load_manifest(common)?;
    let secrets = load_secrets(&manifest);
    let lookup = |key: &str| {
        secrets
            .additions
            .get(key)
            .cloned()
            .or_else(|| std::env::var(key).ok())
    };
    let store = state_files::open_store()?;
    let streams: Vec<_> = manifest
        .pipelines
        .iter()
        .filter(|p| pipeline.is_none_or(|name| p.uuid == name))
        .filter_map(|p| p.stream.as_ref().map(|s| (p, s)))
        .collect();
    if streams.is_empty() {
        return Err(match pipeline {
            Some(name) => format!("This service has no stream named {name}."),
            None => "This service has no streams.".into(),
        });
    }
    for (pipeline, stream) in streams {
        if stream.source.kind != ConnectorKind::Kafka {
            println!(
                "{}: skipped; savepoints keep Kafka offsets, and its source is {}.",
                pipeline.uuid,
                stream.source.kind.as_str()
            );
            continue;
        }
        let config = mage_service_core::io_config::render(
            &Value::Object(stream.source.config.clone()),
            &lookup,
        );
        let positions = savepoints::committed_positions(&config)?;
        let state = state_files::StateFiles::for_pipeline(
            store.as_ref(),
            data_dir(common)
                .join("state")
                .join(executor::sanitize(&pipeline.uuid)),
            &manifest.service.name,
            &pipeline.uuid,
        );
        let taken = savepoints::take(&state, name, positions)?;
        println!(
            "{}: savepoint {name} with {} state files and the offsets of {} partitions.",
            pipeline.uuid, taken.files, taken.partitions
        );
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn check_connections(
    common: &Common,
    pipeline: Option<&str>,
    json: bool,
) -> Result<ExitCode, String> {
    use mage_stream_ports::check::CheckResult;

    let manifest = load_manifest(common)?;
    if let Some(name) = pipeline
        && !manifest
            .pipelines
            .iter()
            .any(|p| p.uuid == name && p.stream.is_some())
    {
        return Err(format!("This service has no stream named {name}."));
    }
    let secrets = load_secrets(&manifest);
    log::set_redactions(secrets.redacted_values());
    let lookup = |name: &str| {
        secrets
            .additions
            .get(name)
            .cloned()
            .or_else(|| std::env::var(name).ok())
    };
    let checked = Box::pin(streams::check_connections(&manifest, pipeline, &lookup)).await;
    let failed = checked
        .iter()
        .any(|c| c.report.result == CheckResult::Failed);
    if json {
        let rows: Vec<serde_json::Value> = checked
            .iter()
            .map(|c| {
                serde_json::json!({
                    "pipeline": c.pipeline,
                    "role": c.role,
                    "kind": c.kind,
                    "result": c.report.result.as_str(),
                    "summary": log::redact(&c.report.summary),
                    "facts": c.report.facts.iter()
                        .map(|(label, value)| serde_json::json!({"label": label, "value": value}))
                        .collect::<Vec<_>>(),
                    "problems": c.report.problems.iter().map(|p| log::redact(p)).collect::<Vec<_>>(),
                })
            })
            .collect();
        println!("{}", serde_json::Value::Array(rows));
    } else if checked.is_empty() {
        println!("This service has no streams.");
    } else {
        for c in &checked {
            println!(
                "{} {} ({}): {}: {}",
                c.pipeline,
                c.role,
                c.kind,
                c.report.result.as_str().replace('_', " "),
                log::redact(&c.report.summary)
            );
            for (label, value) in &c.report.facts {
                println!("    {label}: {value}");
            }
            for problem in &c.report.problems {
                println!("    - {}", log::redact(problem));
            }
        }
    }
    Ok(if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

pub(crate) fn ledger_command(common: &Common, command: LedgerCommand) -> Result<ExitCode, String> {
    let manifest = load_manifest(common)?;
    let location = ledger_location(common, &manifest.service.name)?;
    match (command, &location) {
        (LedgerCommand::Migrate, ledger::Location::Sqlite(path)) => {
            Ledger::open(path)
                .map_err(|e| e.to_string())?
                .release()
                .ok();
            println!(
                "The run history {} is at version {}.",
                path.display(),
                ledger::SQLITE_VERSION
            );
        }
        (LedgerCommand::Migrate, ledger::Location::Postgres { url, schema, .. }) => {
            let version = ledger::postgres_version(url, schema, true).map_err(|e| e.to_string())?;
            if version.current == version.known {
                println!(
                    "The run history in schema {schema} is at version {}.",
                    version.known
                );
            } else {
                println!(
                    "Migrated the run history in schema {schema} from version {} to {}.",
                    version.current, version.known
                );
            }
        }
        (LedgerCommand::Import { .. }, ledger::Location::Sqlite(_)) => {
            return Err(
                "Importing copies a SQLite run history into PostgreSQL: set \
                 MAGE_SERVICE_LEDGER_URL."
                    .into(),
            );
        }
        (LedgerCommand::Import { path }, ledger::Location::Postgres { schema, .. }) => {
            let ledger = Ledger::open_at(&location, common.ledger_migrate == Switch::On)
                .map_err(|e| e.to_string())?;
            let copied = ledger.import_sqlite(&path).map_err(|e| e.to_string())?;
            let _ = ledger.release();
            println!(
                "Copied {copied} run(s) from {} into schema {schema}.",
                path.display()
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn data_dir(common: &Common) -> PathBuf {
    common
        .data
        .clone()
        .unwrap_or_else(|| common.dir.join("data"))
}
