//! Pipelines and runs: health, starting runs and waiting for them, listing runs, logs and
//! cancelling.

use super::{
    Access, AdmissionError, ApiError, ApiResult, AppState, Deserialize, Duration, Extension,
    HeaderMap, IntoResponse, Json, MAX_WAIT_SECONDS, Path, Query, RequestTrace, Response,
    RunDetail, RunRequest, RunStatus, State, StatusCode, Value, authorize, header, inline_output,
    json,
};

/// The service's health. A stream that stopped on an error makes it unhealthy, so an
/// orchestrator restarts the service and the stream reads on from its last commit; a
/// service that answered "ok" kept a stopped stream for good (I-789).
/// `MAGE_SERVICE_HEALTH_STREAMS=off` keeps such a service healthy.
pub(crate) async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let stopped = if std::env::var("MAGE_SERVICE_HEALTH_STREAMS")
        .is_ok_and(|v| v.trim().eq_ignore_ascii_case("off"))
    {
        Vec::new()
    } else {
        crate::serving::stopped_streams(&state.service)
    };
    let (status, code) = if state.service.shutting_down() {
        ("stopping", StatusCode::SERVICE_UNAVAILABLE)
    } else if !stopped.is_empty() {
        ("stream stopped", StatusCode::SERVICE_UNAVAILABLE)
    } else {
        ("ok", StatusCode::OK)
    };
    let mut body = json!({
        "status": status,
        "service": state.service.manifest.service.name,
        "pipelines": state.service.manifest.pipelines.len(),
        "running_runs": state.service.running_runs(),
    });
    if !stopped.is_empty() {
        body["stopped_streams"] = stopped
            .into_iter()
            .map(|(name, error)| (name, Value::String(error)))
            .collect::<serde_json::Map<_, _>>()
            .into();
    }
    (code, Json(body))
}

pub(crate) async fn pipelines(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    let pipelines: Vec<Value> = state
        .service
        .manifest
        .pipelines
        .iter()
        .map(|p| {
            json!({
                "id": p.uuid,
                "name": p.name,
                "description": p.description,
                "blocks": p.blocks.iter().map(|b| json!({
                    "id": b.uuid,
                    "type": b.block_type.as_str(),
                    "language": b.language,
                    "upstream": b.upstream,
                })).collect::<Vec<_>>(),
                "variables": p.variables.keys().collect::<Vec<_>>(),
                "triggers": p.triggers.iter().map(|t| json!({
                    "name": t.name, "kind": t.kind, "schedule": t.describe(), "active": t.active,
                    "after_pipeline": t.after_pipeline, "after_status": t.after_status,
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    Ok(Json(json!({"pipelines": pipelines})))
}

#[derive(Deserialize)]
pub(crate) struct WaitQuery {
    wait: Option<u64>,
    /// A block whose output the response carries once the run completes.
    output: Option<String>,
}

/// The run request in a body; empty is a run with the pipeline's own variables. Integers too
/// large for 64 bits are refused rather than rounded.
pub(crate) fn run_request(body: &[u8]) -> ApiResult<RunRequest> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(RunRequest::default());
    }
    let text = std::str::from_utf8(body).map_err(|_| {
        ApiError(
            StatusCode::BAD_REQUEST,
            "the body is not UTF-8 JSON.".into(),
        )
    })?;
    if let Some(message) = mage_service_core::json::check_integers(text, "The request") {
        return Err(ApiError(StatusCode::BAD_REQUEST, message));
    }
    serde_json::from_str(text).map_err(|error| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("the body is not a valid run request: {error}"),
        )
    })
}

/// Checks a run's variables against the pipeline's declared types, as `MageML` checks them
/// before a run, and gives the declared ones their types: a wrong value is refused (400)
/// with every problem named, and no run starts (I-1077).
fn typed_variables(state: &AppState, pipeline: &str, request: &mut RunRequest) -> ApiResult<()> {
    let Some(definition) = state
        .service
        .manifest
        .pipelines
        .iter()
        .find(|p| p.uuid == pipeline)
    else {
        return Ok(());
    };
    if definition.variable_types.is_empty() {
        return Ok(());
    }
    let mut merged = definition.variables.clone();
    merged.extend(request.variables.clone());
    let typed = mage_service_core::run_variables::check(&definition.variable_types, &merged)
        .map_err(|problems| ApiError(StatusCode::BAD_REQUEST, problems.join(" ")))?;
    for (name, value) in typed {
        if request.variables.contains_key(&name) {
            request.variables.insert(name, value);
        }
    }
    Ok(())
}

pub(crate) async fn create_run(
    State(state): State<AppState>,
    Path(pipeline): Path<String>,
    Query(query): Query<WaitQuery>,
    trace: Option<Extension<RequestTrace>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult<Response> {
    authorize(&state, &headers, Access::Write)?;
    let mut request = run_request(&body)?;
    typed_variables(&state, &pipeline, &mut request)?;
    if let Some(key) = &request.idempotency_key
        && (key.is_empty() || key.len() > 200)
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "idempotency_key must have 1 to 200 characters.".into(),
        ));
    }
    let (id, created) = state
        .service
        .submit_traced(
            &pipeline,
            "api",
            &request.variables,
            request.idempotency_key.as_deref(),
            trace.and_then(|Extension(RequestTrace(context))| context),
        )
        .map_err(|error| match error {
            AdmissionError::UnknownPipeline(_) => {
                ApiError(StatusCode::NOT_FOUND, error.to_string())
            }
            AdmissionError::ShuttingDown => {
                ApiError(StatusCode::SERVICE_UNAVAILABLE, error.to_string())
            }
            AdmissionError::Ledger(e) => e.into(),
        })?;
    let mut detail =
        state.service.ledger.run(&id)?.ok_or_else(|| {
            ApiError(StatusCode::INTERNAL_SERVER_ERROR, "the run vanished".into())
        })?;
    if let Some(seconds) = query.wait {
        let deadline =
            tokio::time::Instant::now() + Duration::from_secs(seconds.min(MAX_WAIT_SECONDS));
        let started = tokio::time::Instant::now();
        while !detail.run.status.finished() && tokio::time::Instant::now() < deadline {
            // Checks often at first, so a short run (an inference) answers without a
            // delay; a ledger read takes microseconds.
            let pause = if started.elapsed() < Duration::from_secs(1) {
                5
            } else {
                50
            };
            tokio::time::sleep(Duration::from_millis(pause)).await;
            if let Some(current) = state.service.ledger.run(&id)? {
                detail = current;
            }
        }
    }
    let code = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let mut body = serde_json::to_value(&detail)
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    if let Some(block) = &query.output
        && detail.run.status == RunStatus::Completed
    {
        inline_output(&state, &detail, block, &mut body).await?;
    }
    Ok((
        code,
        [(header::LOCATION, format!("/v1/runs/{id}"))],
        Json(body),
    )
        .into_response())
}

#[derive(Deserialize)]
pub(crate) struct ListQuery {
    pipeline: Option<String>,
    status: Option<String>,
    limit: Option<u32>,
}

pub(crate) async fn list_runs(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    runs_response(
        &state,
        query.pipeline.as_deref(),
        query.status.as_deref(),
        query.limit,
    )
}

pub(crate) async fn pipeline_runs(
    State(state): State<AppState>,
    Path(pipeline): Path<String>,
    Query(query): Query<ListQuery>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    if state.service.manifest.pipeline(&pipeline).is_none() {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("the service has no pipeline {pipeline}"),
        ));
    }
    runs_response(
        &state,
        Some(&pipeline),
        query.status.as_deref(),
        query.limit,
    )
}

pub(crate) fn runs_response(
    state: &AppState,
    pipeline: Option<&str>,
    status: Option<&str>,
    limit: Option<u32>,
) -> ApiResult<Json<Value>> {
    let status = match status {
        None => None,
        Some(text) => Some(RunStatus::parse(text).ok_or_else(|| {
            ApiError(
                StatusCode::BAD_REQUEST,
                "status is one of queued, running, completed, failed, cancelled.".into(),
            )
        })?),
    };
    let runs =
        state
            .service
            .ledger
            .list_runs(pipeline, status, limit.unwrap_or(50).clamp(1, 1000))?;
    Ok(Json(json!({"runs": runs})))
}

pub(crate) async fn run(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> ApiResult<Json<RunDetail>> {
    authorize(&state, &headers, Access::Read)?;
    state
        .service
        .ledger
        .run(&id)?
        .map(Json)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, format!("no run {id}")))
}

#[derive(Deserialize)]
pub(crate) struct LogQuery {
    block: Option<String>,
    tail: Option<usize>,
    format: Option<String>,
    /// Only the lines after the first `after`: a reader that follows a run passes the
    /// `next` of its last answer.
    after: Option<usize>,
}

pub(crate) async fn logs(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<LogQuery>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    authorize(&state, &headers, Access::Read)?;
    if state.service.ledger.run(&id)?.is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("no run {id}")));
    }
    let path = state.service.run_dir(&id).join("run.log");
    let text = match tokio::fs::read_to_string(&path).await {
        Ok(text) => text,
        // Another instance ran it: a shared run history keeps its lines.
        Err(_) => match state.service.ledger.logs(&id)? {
            Some(lines) => lines.join("\n"),
            None => match state.service.ledger.other_owner(&id)? {
                // An empty log would read as a run that printed nothing.
                Some((instance, host)) => {
                    return Err(ApiError(
                        StatusCode::CONFLICT,
                        format!(
                            "Run {id} ran on instance {instance}{}; its log is on that \
                         instance's data volume.",
                            if host.is_empty() {
                                String::new()
                            } else {
                                format!(" (host {host})")
                            }
                        ),
                    ));
                }
                None => String::new(),
            },
        },
    };
    let mut lines: Vec<Value> = text
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|line| match &query.block {
            Some(block) => line.get("block").and_then(Value::as_str) == Some(block.as_str()),
            None => true,
        })
        .collect();
    let total = lines.len();
    if let Some(after) = query.after {
        lines.drain(..after.min(lines.len()));
    }
    if let Some(tail) = query.tail
        && lines.len() > tail
    {
        lines.drain(..lines.len() - tail);
    }
    if query.format.as_deref() == Some("text") {
        let text: String = lines
            .iter()
            .map(|line| {
                let ts = line.get("ts").and_then(Value::as_str).unwrap_or("");
                let block = line.get("block").and_then(Value::as_str);
                let message = line.get("message").and_then(Value::as_str).unwrap_or("");
                match block {
                    Some(block) => format!("{ts} [{block}] {message}\n"),
                    None => format!("{ts} {message}\n"),
                }
            })
            .collect();
        return Ok(([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], text).into_response());
    }
    Ok(Json(json!({"lines": lines, "next": total})).into_response())
}

pub(crate) async fn cancel(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Write)?;
    if state.service.ledger.run(&id)?.is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("no run {id}")));
    }
    let cancelled = state.service.cancel(&id)?;
    Ok(Json(json!({"id": id, "cancelling": cancelled})))
}
