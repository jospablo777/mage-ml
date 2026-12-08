//! Streams: their status, ingest over HTTP, the tap, savepoints, broadcast values and keyed
//! state.

use super::{
    Access, ApiError, ApiResult, AppState, Arc, Deserialize, Duration, HeaderMap, IntoResponse,
    Json, Path, Query, Response, State, StatusCode, Value, authorize, header, json,
};

/// The embedded models with the metadata recorded at export: version, run, flavors,
/// signature, params and metrics.
/// `GET /v1/streams`: each stream's state, counts, acknowledged positions and last error.
pub(crate) async fn streams(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    let streams = state
        .service
        .streams
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let list: Vec<Value> = streams
        .iter()
        .map(|(pipeline, status)| {
            let status = status.lock().map(|s| s.clone()).unwrap_or_default();
            let mut value = json!(status);
            value["pipeline"] = json!(pipeline);
            value
        })
        .collect();
    Ok(Json(json!({ "streams": list })))
}

/// `POST /v1/streams/{pipeline}/messages`: a webhook's messages for a stream with an HTTP
/// source (ADR-0031). The answer is 200 only once every required sink confirmed them; 503
/// with `Retry-After` when the stream is busy or stopped, 504 when they were not confirmed in
/// time. An `Idempotency-Key` header makes a retry safe.
pub(crate) async fn ingest(
    State(state): State<AppState>,
    Path(pipeline): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    match ingest_messages(&state, &pipeline, &headers, &body).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

pub(crate) async fn ingest_messages(
    state: &AppState,
    pipeline: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> ApiResult<Response> {
    use mage_connector_http::{IngestError, IngestOutcome};

    authorize(state, headers, Access::Ingest)?;
    let ingest = state
        .service
        .ingest
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(pipeline)
        .cloned()
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                format!("The service has no stream {pipeline} with an HTTP source."),
            )
        })?;
    if body.len() > ingest.max_bytes {
        return Err(ApiError(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "The request has {} bytes; this stream takes at most {}.",
                body.len(),
                ingest.max_bytes
            ),
        ));
    }
    if let Some(check) = &ingest.signature {
        let value = headers
            .get(check.header.as_str())
            .and_then(|v| v.to_str().ok());
        if !check.verify(value, body) {
            return Err(ApiError(
                StatusCode::UNAUTHORIZED,
                format!("The {} header does not sign this request.", check.header),
            ));
        }
    }
    let stopped = state
        .service
        .streams
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(pipeline)
        .and_then(|s| s.lock().ok().map(|s| (s.state, s.last_error.clone())))
        .filter(|(stream_state, _)| *stream_state == crate::stream::StreamState::Failed);
    if let Some((_, error)) = stopped {
        return Ok(busy(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!(
                "The stream stopped: {}",
                error.unwrap_or_else(|| "see its log".into())
            ),
            Duration::from_secs(30),
        ));
    }
    let messages = parse_messages(headers, body)?;
    let key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(str::to_string)
        .or_else(|| {
            // Senders that cannot set the header (Amplitude) identify a message in its body.
            ingest
                .key_field
                .as_deref()
                .and_then(|field| mage_connector_http::key_from_field(&messages, field))
        });
    if key.as_ref().is_some_and(|k| k.len() > 200) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "The Idempotency-Key has more than 200 characters.".into(),
        ));
    }
    match ingest.handle.submit(messages, key).await {
        Ok(IngestOutcome::Delivered { messages }) => {
            Ok(Json(json!({"accepted": messages})).into_response())
        }
        Ok(IngestOutcome::Duplicate { messages }) => {
            Ok(Json(json!({"accepted": messages, "duplicate": true})).into_response())
        }
        Err(error @ IngestError::Busy { retry_after }) => Ok(busy(
            StatusCode::SERVICE_UNAVAILABLE,
            &error.to_string(),
            retry_after,
        )),
        Err(error @ IngestError::Unavailable(_)) => Ok(busy(
            StatusCode::SERVICE_UNAVAILABLE,
            &error.to_string(),
            Duration::from_secs(5),
        )),
        Err(error @ IngestError::Timeout) => {
            Err(ApiError(StatusCode::GATEWAY_TIMEOUT, error.to_string()))
        }
        Err(error @ IngestError::Empty) => {
            Err(ApiError(StatusCode::BAD_REQUEST, error.to_string()))
        }
    }
}

pub(crate) fn busy(status: StatusCode, message: &str, retry_after: Duration) -> Response {
    let seconds = retry_after.as_secs().max(1).to_string();
    (
        status,
        [(header::RETRY_AFTER, seconds)],
        Json(json!({"error": message})),
    )
        .into_response()
}

/// A JSON array of messages, one JSON message, or JSON lines (`application/x-ndjson`); each
/// message is kept as the JSON it is.
pub(crate) fn parse_messages(
    headers: &HeaderMap,
    body: &[u8],
) -> ApiResult<Vec<Box<serde_json::value::RawValue>>> {
    use serde_json::value::RawValue;

    let invalid = |error: String| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("The body is not JSON messages: {error}"),
        )
    };
    let text = std::str::from_utf8(body).map_err(|_| invalid("it is not UTF-8".into()))?;
    let lines = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("ndjson") || v.contains("jsonlines"));
    if lines {
        return text
            .lines()
            .enumerate()
            .filter(|(_, line)| !line.trim().is_empty())
            .map(|(number, line)| {
                RawValue::from_string(line.trim().to_string())
                    .map_err(|e| invalid(format!("line {}: {e}", number + 1)))
            })
            .collect();
    }
    if text.trim_start().starts_with('[') {
        let messages: Vec<Box<RawValue>> =
            serde_json::from_str(text).map_err(|e| invalid(e.to_string()))?;
        return Ok(messages);
    }
    let message: Box<RawValue> = serde_json::from_str(text).map_err(|e| invalid(e.to_string()))?;
    Ok(vec![message])
}

#[derive(Deserialize)]
pub(crate) struct TapQuery {
    point: Option<String>,
    limit: Option<usize>,
}

fn no_stream(pipeline: &str) -> ApiError {
    ApiError(
        StatusCode::NOT_FOUND,
        format!("The service has no stream {pipeline}."),
    )
}

/// A copy of the status of the stream of `pipeline`; 404 for a stream not running here.
fn stream_status(state: &AppState, pipeline: &str) -> ApiResult<crate::stream::StreamStatus> {
    let streams = state
        .service
        .streams
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let shared = streams.get(pipeline).ok_or_else(|| no_stream(pipeline))?;
    let status = shared
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    Ok(status)
}

/// The last messages at a tap point of a stream (`source` by default), oldest first, and the
/// points there are. Only with `MAGE_SERVICE_TAP=on`, as development runs set it.
pub(crate) async fn stream_tap(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(pipeline): Path<String>,
    Query(query): Query<TapQuery>,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    let status = stream_status(&state, &pipeline)?;
    if !status.tap_enabled {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "The tap is off: development runs turn it on (MAGE_SERVICE_TAP=on), since it \
             keeps message data."
                .into(),
        ));
    }
    let point = query.point.unwrap_or_else(|| "source".into());
    let limit = query
        .limit
        .unwrap_or(crate::stream::TAP_SIZE)
        .min(crate::stream::TAP_SIZE);
    let kept = status.taps.get(&point).cloned().unwrap_or_default();
    let messages: Vec<_> = kept.iter().skip(kept.len().saturating_sub(limit)).collect();
    Ok(Json(json!({
        "pipeline": pipeline,
        "point": point,
        "points": status.taps.keys().collect::<Vec<_>>(),
        "messages": messages,
    })))
}

pub(crate) async fn stream_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(pipeline): Path<String>,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    let status = stream_status(&state, &pipeline)?;
    let mut value = json!(status);
    value["pipeline"] = json!(pipeline);
    Ok(Json(value))
}

#[derive(Deserialize)]
pub(crate) struct SavepointBody {
    name: String,
}

/// `POST /v1/streams/{pipeline}/savepoints` with `{"name": ...}`: a savepoint of the running
/// stream (savepoints.rs): paused until settled, taken, resumed.
pub(crate) async fn savepoint(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(pipeline): Path<String>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    use crate::savepoints::Refusal;

    authorize(&state, &headers, Access::Write)?;
    let body: SavepointBody = serde_json::from_slice(&body).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("Send {{\"name\": \"before-v2\"}}: {e}"),
        )
    })?;
    match crate::savepoints::take_running(&state.service, &pipeline, &body.name).await {
        Ok((taken, paused)) => {
            crate::log::info(&format!(
                "Stream {pipeline}: savepoint {} taken while it ran ({} state files, the \
                 offsets of {} partitions; paused {} ms).",
                body.name,
                taken.files,
                taken.partitions,
                paused.as_millis()
            ));
            Ok(Json(json!({
                "pipeline": pipeline,
                "name": body.name,
                "files": taken.files,
                "partitions": taken.partitions,
                "paused_ms": u64::try_from(paused.as_millis()).unwrap_or(u64::MAX),
            })))
        }
        Err(Refusal::Invalid(m)) => Err(ApiError(StatusCode::BAD_REQUEST, m)),
        Err(Refusal::Missing(m)) => Err(ApiError(StatusCode::NOT_FOUND, m)),
        Err(Refusal::Unsettled(m)) => Err(ApiError(StatusCode::SERVICE_UNAVAILABLE, m)),
        Err(Refusal::Failed(m)) => Err(ApiError(StatusCode::INTERNAL_SERVER_ERROR, m)),
    }
}

/// A running stream's broadcast values (broadcast.rs); 404 for a stream not running here.
pub(crate) fn stream_broadcast(
    state: &AppState,
    pipeline: &str,
) -> ApiResult<Arc<crate::broadcast::Broadcast>> {
    let running = state
        .service
        .streams
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(pipeline);
    if !running {
        return Err(no_stream(pipeline));
    }
    state
        .service
        .broadcast(pipeline)
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e))
}

pub(crate) fn broadcast_error(error: crate::broadcast::BroadcastError) -> ApiError {
    use crate::broadcast::BroadcastError;
    match error {
        BroadcastError::Invalid(m) => ApiError(StatusCode::BAD_REQUEST, m),
        BroadcastError::Missing(m) => ApiError(StatusCode::NOT_FOUND, m),
        BroadcastError::Store(m) => ApiError(StatusCode::INTERNAL_SERVER_ERROR, m),
    }
}

/// The store is a file or an object store: read and written off the async threads.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> ApiResult<T> + Send + 'static,
) -> ApiResult<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
}

/// `GET /v1/streams/{pipeline}/broadcast`: each broadcast value with its version, when it
/// changed and who changed it, and the versions batches run with now.
pub(crate) async fn broadcast_values(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(pipeline): Path<String>,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    let broadcast = stream_broadcast(&state, &pipeline)?;
    let values = blocking(move || {
        broadcast
            .list()
            .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e))
    })
    .await?;
    Ok(Json(json!({"pipeline": pipeline, "values": values})))
}

#[derive(Deserialize)]
pub(crate) struct BroadcastBody {
    /// The value; kept as its text, so numbers keep every digit.
    value: Option<Box<serde_json::value::RawValue>>,
    by: Option<String>,
    reason: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct BroadcastRemoval {
    by: Option<String>,
    reason: Option<String>,
}

/// `PUT /v1/streams/{pipeline}/broadcast/{name}` with `{"value": ..., "by": ..., "reason":
/// ...}`: sets the value; batches that start from now on run with it.
pub(crate) async fn broadcast_put(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((pipeline, name)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Write)?;
    let broadcast = stream_broadcast(&state, &pipeline)?;
    let body: BroadcastBody = serde_json::from_slice(&body).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("Send {{\"value\": <JSON>, \"by\": ..., \"reason\": ...}}: {e}"),
        )
    })?;
    let Some(value) = body.value else {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "Send the value as {\"value\": <JSON>}; to remove a value, DELETE it.".into(),
        ));
    };
    let (by, reason) = (body.by, body.reason);
    let (set_name, logged_by) = (name.clone(), by.clone());
    let entry = blocking(move || {
        broadcast
            .put(&set_name, value, by, reason)
            .map_err(broadcast_error)
    })
    .await?;
    crate::log::info(&format!(
        "Stream {pipeline}: broadcast {name} set to version {}{}.",
        entry.version,
        logged_by.map(|b| format!(" by {b}")).unwrap_or_default()
    ));
    Ok(Json(
        json!({"pipeline": pipeline, "name": name, "entry": entry}),
    ))
}

/// `DELETE /v1/streams/{pipeline}/broadcast/{name}?by=&reason=`: removes the value; the
/// history keeps it.
pub(crate) async fn broadcast_remove(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((pipeline, name)): Path<(String, String)>,
    Query(query): Query<BroadcastRemoval>,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Write)?;
    let broadcast = stream_broadcast(&state, &pipeline)?;
    let removed_name = name.clone();
    let entry = blocking(move || {
        broadcast
            .remove(&removed_name, query.by, query.reason)
            .map_err(broadcast_error)
    })
    .await?;
    crate::log::info(&format!(
        "Stream {pipeline}: broadcast {name} removed (version {}).",
        entry.version
    ));
    Ok(Json(
        json!({"pipeline": pipeline, "name": name, "removed": true, "entry": entry}),
    ))
}

/// `GET /v1/streams/{pipeline}/broadcast/{name}/history`: every version, oldest first.
pub(crate) async fn broadcast_history(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((pipeline, name)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    let broadcast = stream_broadcast(&state, &pipeline)?;
    let read_name = name.clone();
    let history = blocking(move || broadcast.history(&read_name).map_err(broadcast_error)).await?;
    Ok(Json(
        json!({"pipeline": pipeline, "name": name, "history": history}),
    ))
}

#[derive(Deserialize)]
pub(crate) struct StateQuery {
    key: Option<String>,
}

/// `GET /v1/streams/{pipeline}/state/{block}?key=`: a key's current value and timer in a
/// block's keyed state, changes of batches not yet committed included, from the partitions
/// this instance reads; without `key`, the keys and timers each partition holds.
pub(crate) async fn stream_state(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((pipeline, block)): Path<(String, String)>,
    Query(query): Query<StateQuery>,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    let (field, view) = state
        .service
        .stream_state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&(pipeline.clone(), block.clone()))
        .cloned()
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                format!(
                    "Stream {pipeline} has no block {block} with keyed state running here; a \
                     block keeps state with state_key in its configuration."
                ),
            )
        })?;
    let partitions = crate::keyed_state::counts(&view);
    let Some(key) = query.key else {
        return Ok(Json(json!({
            "pipeline": pipeline,
            "block": block,
            "state_key": field,
            "partitions": partitions
                .iter()
                .map(|(p, keys, timers)| json!({"partition": p, "keys": keys, "timers": timers}))
                .collect::<Vec<_>>(),
        })));
    };
    match crate::keyed_state::lookup(&view, &key) {
        Some(found) => Ok(Json(json!({
            "pipeline": pipeline,
            "block": block,
            "key": key,
            "partition": found.partition,
            "value": found.value,
            "timer": found.timer,
        }))),
        None => Err(ApiError(
            StatusCode::NOT_FOUND,
            format!(
                "Block {block} holds no state for {field} {key} in the partitions this instance \
                 reads ({}).",
                if partitions.is_empty() {
                    "none yet".to_string()
                } else {
                    partitions
                        .iter()
                        .map(|(p, _, _)| p.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                }
            ),
        )),
    }
}
