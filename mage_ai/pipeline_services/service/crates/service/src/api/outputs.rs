//! Block outputs of a run: inline values, Arrow IPC frames as rows, and shared outputs.

use super::{
    Access, ApiError, ApiResult, AppState, Deserialize, HeaderMap, IntoResponse, Json, Path, Query,
    Response, RunDetail, State, StatusCode, Value, authorize, header, json,
};

/// Largest output a run's response carries; larger ones are read from `output_url`.
pub(crate) const MAX_INLINE_OUTPUT: u64 = 8 * 1024 * 1024;

/// The block's JSON output in the response as `output`; other kinds as `output_url`.
pub(crate) async fn inline_output(
    state: &AppState,
    detail: &RunDetail,
    block: &str,
    body: &mut Value,
) -> ApiResult<()> {
    let record = output_record(detail, block, 0)?;
    let url = format!("/v1/runs/{}/output?block={block}", detail.run.id);
    let path = match output_path(state, record) {
        Ok(path) => path,
        // Another instance on the run history ran it: the history's copy, as the output
        // endpoint reads it. It answered 403 (I-920); when the history has no copy (larger
        // than MAGE_SERVICE_SHARED_OUTPUT_MB), the run still completed: the URL says where.
        Err(error) if matches!(error.0, StatusCode::GONE | StatusCode::FORBIDDEN) => {
            if let Ok(path) = shared_output(state, &detail.run.id, block, 0, record, error) {
                path
            } else {
                body["output_url"] = json!(url);
                return Ok(());
            }
        }
        Err(error) => return Err(error),
    };
    let small = std::fs::metadata(&path).is_ok_and(|m| m.len() <= MAX_INLINE_OUTPUT);
    let rows = if small && is_ipc_frame(record) {
        let path = path.clone();
        tokio::task::spawn_blocking(move || ipc_rows_json(&path))
            .await
            .ok()
            .and_then(Result::ok)
    } else {
        None
    };
    if record.get("kind").and_then(Value::as_str) == Some("json") && small {
        let text = tokio::fs::read_to_string(&path)
            .await
            .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        body["output"] = serde_json::from_str(&text)
            .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    } else if let Some(rows) = rows {
        body["output"] = rows;
    } else {
        body["output_url"] = json!(url);
    }
    Ok(())
}

/// A frame stored as an Arrow IPC file, as Python, R and Rust blocks write them.
pub(crate) fn is_ipc_frame(record: &Value) -> bool {
    record.get("kind").and_then(Value::as_str) == Some("frame")
        && record
            .get("format")
            .and_then(Value::as_str)
            .unwrap_or("ipc")
            == "ipc"
}

/// The rows of an Arrow IPC file as a JSON array of objects, one per row.
pub(crate) fn ipc_rows_json(path: &std::path::Path) -> Result<Value, String> {
    let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let reader = arrow_ipc::reader::FileReader::try_new(file, None).map_err(|e| e.to_string())?;
    // Every row has every column; a missing value is null.
    let mut writer = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, arrow_json::writer::JsonArray>(Vec::new());
    for batch in reader {
        let batch = batch.map_err(|e| e.to_string())?;
        writer.write(&batch).map_err(|e| e.to_string())?;
    }
    writer.finish().map_err(|e| e.to_string())?;
    let bytes = writer.into_inner();
    if bytes.is_empty() {
        return Ok(json!([]));
    }
    // A float NaN or infinity has no JSON form; such a frame is served as Arrow.
    serde_json::from_slice(&bytes).map_err(|e| e.to_string())
}

/// A block's output record from a run, by position.
pub(crate) fn output_record<'a>(
    detail: &'a RunDetail,
    block: &str,
    index: usize,
) -> ApiResult<&'a Value> {
    let summary = detail
        .blocks
        .iter()
        .find(|b| b.block == block)
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                format!("run {} has no block {block}", detail.run.id),
            )
        })?;
    summary.outputs.get(index).ok_or_else(|| {
        ApiError(
            StatusCode::NOT_FOUND,
            format!(
                "block {block} of run {} has no output {index}; it has {}",
                detail.run.id,
                summary.outputs.len()
            ),
        )
    })
}

/// The output file of a record, which must be in the service's data directory.
pub(crate) fn output_path(state: &AppState, record: &Value) -> ApiResult<std::path::PathBuf> {
    let path = record
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "the output has no file".into()))?;
    let path = std::fs::canonicalize(path).map_err(|_| {
        ApiError(
            StatusCode::GONE,
            "the output file is gone; runs older than the retention period lose them".into(),
        )
    })?;
    let data_dir = std::fs::canonicalize(&state.service.data_dir)
        .unwrap_or_else(|_| state.service.data_dir.clone());
    if !path.starts_with(&data_dir) {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "the output is outside the service data".into(),
        ));
    }
    Ok(path)
}

/// An output another instance wrote, from the shared run history, cached in this
/// instance's data directory; a 409 naming that instance when the run history does not
/// keep it, else `missing`, the error the file gave.
pub(crate) fn shared_output(
    state: &AppState,
    run_id: &str,
    block: &str,
    index: usize,
    record: &Value,
    missing: ApiError,
) -> ApiResult<std::path::PathBuf> {
    if let Some(bytes) = state.service.ledger.output(run_id, block, index)? {
        let extension =
            std::path::Path::new(record.get("path").and_then(Value::as_str).unwrap_or(""))
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or("bin")
                .to_string();
        let cache = state
            .service
            .data_dir
            .join("shared-outputs")
            .join(crate::executor::sanitize(run_id))
            .join(format!(
                "{}-{index}.{extension}",
                crate::executor::sanitize(block)
            ));
        if !cache.exists() {
            let write = || -> std::io::Result<()> {
                std::fs::create_dir_all(cache.parent().unwrap_or(&cache))?;
                let temporary = cache.with_extension("tmp");
                std::fs::write(&temporary, &bytes)?;
                std::fs::rename(&temporary, &cache)
            };
            write().map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        }
        return Ok(cache);
    }
    if let Some((instance, host)) = state.service.ledger.other_owner(run_id)? {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!(
                "Run {run_id} ran on instance {instance}{}; this output is larger than the \
                 {} MiB the run history keeps (MAGE_SERVICE_SHARED_OUTPUT_MB), so it is on \
                 that instance's data volume.",
                if host.is_empty() {
                    String::new()
                } else {
                    format!(" (host {host})")
                },
                crate::service::shared_output_bytes() / 1024 / 1024
            ),
        ));
    }
    Err(missing)
}

/// The media type an output kind is served as; None for kinds only Python can read.
pub(crate) fn content_type(record: &Value) -> Option<&'static str> {
    match (
        record.get("kind").and_then(Value::as_str),
        record.get("format").and_then(Value::as_str),
    ) {
        (Some("json"), _) => Some("application/json"),
        (Some("frame"), Some("parquet")) => Some("application/vnd.apache.parquet"),
        (Some("frame"), _) => Some("application/vnd.apache.arrow.file"),
        (Some("numpy"), _) => Some("application/octet-stream"),
        _ => None,
    }
}

#[derive(Deserialize)]
pub(crate) struct OutputQuery {
    block: String,
    index: Option<usize>,
    /// `json` serves a frame as JSON rows instead of its Arrow file.
    format: Option<String>,
}

/// A block's stored output, as its file: JSON, an Arrow IPC file, Parquet or `NumPy`.
pub(crate) async fn output(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<OutputQuery>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    authorize(&state, &headers, Access::Read)?;
    let detail = state
        .service
        .ledger
        .run(&id)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, format!("no run {id}")))?;
    let record = output_record(&detail, &query.block, query.index.unwrap_or(0))?;
    if let Some(value) = record.get("value") {
        return Ok(Json(value.clone()).into_response());
    }
    let media = content_type(record).ok_or_else(|| {
        ApiError(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            format!(
                "block {} returned a {} output, which only Python can read; return a \
                 DataFrame, a list or a dict to serve it",
                query.block,
                record
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("pickled")
            ),
        )
    })?;
    let index = query.index.unwrap_or(0);
    let path = match output_path(&state, record) {
        Ok(path) => path,
        // Not on this instance (gone, or another instance's data on this machine): another
        // instance ran the run.
        Err(error) if matches!(error.0, StatusCode::GONE | StatusCode::FORBIDDEN) => {
            shared_output(&state, &id, &query.block, index, record, error)?
        }
        Err(error) => return Err(error),
    };
    if query.format.as_deref() == Some("json") && is_ipc_frame(record) {
        let rows = tokio::task::spawn_blocking(move || ipc_rows_json(&path))
            .await
            .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            .map_err(|e| {
                ApiError(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!("the frame cannot be written as JSON ({e}); read it as Arrow"),
                )
            })?;
        return Ok(Json(rows).into_response());
    }
    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(([(header::CONTENT_TYPE, media)], bytes).into_response())
}
