//! One run without serving: `mage-service run`, and its printed result.

use super::{
    BlockStatus, Common, Duration, ExitCode, Map, Path, RunArgs, RunStatus, Service, Value,
    WarmPython, lineage, log, shutdown_signal, start_service, terminate_signal, traces,
};

pub(crate) fn parse_variables(pairs: &[String]) -> Result<Map<String, Value>, String> {
    let mut variables = Map::new();
    for pair in pairs {
        let (key, value) = pair
            .split_once('=')
            .ok_or_else(|| format!("--var {pair:?} is not KEY=VALUE"))?;
        let value =
            serde_json::from_str(value).unwrap_or_else(|_| Value::String(value.to_string()));
        variables.insert(key.trim().to_string(), value);
    }
    Ok(variables)
}

pub(crate) async fn run_once(common: Common, args: RunArgs) -> Result<ExitCode, String> {
    let terminate = terminate_signal();
    // The run's summary, or its JSON, is alone on stdout; logs go to stderr.
    log::to_stderr();
    let variables = parse_variables(&args.variables)?;
    let service = start_service(
        &common,
        false,
        0,
        WarmPython::WithRunOf(args.pipeline.clone()),
    )
    .await?;
    if service.manifest.pipeline(&args.pipeline).is_none() {
        let names: Vec<_> = service
            .manifest
            .pipelines
            .iter()
            .map(|p| p.uuid.as_str())
            .collect();
        return Err(format!(
            "The service has no pipeline {}; it has {}.",
            args.pipeline,
            names.join(", ")
        ));
    }
    let (run_id, _) = service
        .submit(&args.pipeline, "cli", &variables, None)
        .map_err(|e| e.to_string())?;
    let dispatcher = tokio::spawn(service.clone().dispatch());
    let interrupted = tokio::select! {
        () = wait_for_run(&service, &run_id) => None,
        stop = shutdown_signal(terminate) => Some(stop),
    };
    if let Some(stop) = interrupted {
        log::warn(&format!("Interrupted by {stop}: cancelling the run."));
        let _ = service.cancel(&run_id);
    }
    service
        .shutdown(Duration::from_secs(if interrupted.is_some() {
            5
        } else {
            0
        }))
        .await;
    let _ = tokio::time::timeout(Duration::from_secs(15), dispatcher).await;
    let _ = service.ledger.release();
    traces::flush(Duration::from_secs(5));
    lineage::flush(Duration::from_secs(5));
    let detail = service
        .ledger
        .run(&run_id)
        .map_err(|e| e.to_string())?
        .ok_or("the run is missing from the run history")?;
    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&detail).unwrap_or_default()
        );
    } else {
        print_run(&detail, &service.run_dir(&run_id));
    }
    Ok(if detail.run.status == RunStatus::Completed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

pub(crate) async fn wait_for_run(service: &Service, run_id: &str) {
    loop {
        if let Ok(Some(detail)) = service.ledger.run(run_id)
            && detail.run.status.finished()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub(crate) fn print_run(detail: &mage_service_core::protocol::RunDetail, run_dir: &Path) {
    let run = &detail.run;
    println!();
    println!(
        "{} {}  run {}  {}",
        status_mark(run.status),
        run.pipeline,
        run.id,
        run.duration_ms.map(format_ms).unwrap_or_default()
    );
    let width = detail
        .blocks
        .iter()
        .map(|b| b.block.len())
        .max()
        .unwrap_or(5)
        .max(5);
    for block in &detail.blocks {
        let mark = match block.status {
            BlockStatus::Completed => "ok  ",
            BlockStatus::Failed => "FAIL",
            BlockStatus::UpstreamFailed => "skip",
            BlockStatus::ConditionFailed => "cond",
            BlockStatus::Cancelled => "stop",
            BlockStatus::Pending | BlockStatus::Running => "... ",
        };
        let attempts = if block.attempts > 1 {
            format!("  {} attempts", block.attempts)
        } else {
            String::new()
        };
        println!(
            "  {mark}  {:<width$}  {:>9}{attempts}",
            block.block,
            block.duration_ms.map(format_ms).unwrap_or_default()
        );
        if matches!(
            block.status,
            BlockStatus::Failed | BlockStatus::ConditionFailed
        ) && let Some(error) = &block.error
        {
            for line in error.lines() {
                println!("        {line}");
            }
        }
    }
    if let Some(error) = &run.error
        && run.status != RunStatus::Completed
    {
        println!("\n{error}");
    }
    println!("\nLog: {}", run_dir.join("run.log").display());
}

pub(crate) fn status_mark(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Completed => "COMPLETED",
        RunStatus::Failed => "FAILED",
        RunStatus::Cancelled => "CANCELLED",
        RunStatus::Queued => "QUEUED",
        RunStatus::Running => "RUNNING",
    }
}

pub(crate) fn format_ms(ms: u64) -> String {
    if ms < 1000 {
        format!("{ms} ms")
    } else if ms < 60_000 {
        format!("{:.2} s", ms as f64 / 1000.0)
    } else {
        format!("{}m {:02}s", ms / 60_000, (ms % 60_000) / 1000)
    }
}

/// The port to listen on: `MAGE_SERVICE_PORT` (or --port), else the PORT a platform sets, else
/// 8080. Platforms such as Code Engine and Cloud Run route to PORT; a service that ignored
/// it failed their health checks unless `MAGE_SERVICE_PORT` repeated it (I-21).
pub(crate) fn listen_port(configured: Option<u16>) -> u16 {
    port_from(configured, std::env::var("PORT").ok().as_deref())
}

pub(crate) fn port_from(configured: Option<u16>, platform: Option<&str>) -> u16 {
    configured
        .or_else(|| platform?.trim().parse().ok())
        .unwrap_or(8080)
}
