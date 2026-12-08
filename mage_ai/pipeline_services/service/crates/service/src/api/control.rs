//! Control commands and the snapshot of the service.

use super::{
    Access, ApiError, ApiResult, AppState, ControlCommand, ControlReceipt, ControlRequest,
    HeaderMap, Json, State, StatusCode, Value, authorize,
};

pub(crate) async fn snapshot(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    Ok(Json(
        serde_json::to_value(state.service.snapshot()?).unwrap_or(Value::Null),
    ))
}

pub(crate) async fn control(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ControlRequest>,
) -> ApiResult<Json<ControlReceipt>> {
    authorize(&state, &headers, Access::Write)?;
    let pipeline = state
        .service
        .manifest
        .pipeline(&request.pipeline_id)
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                format!("no pipeline {}", request.pipeline_id),
            )
        })?;
    let (paused, max) = match request.command {
        ControlCommand::Pause {} => (Some(true), None),
        ControlCommand::Resume {} => (Some(false), None),
        ControlCommand::SetConcurrency { max_in_flight } => {
            if !(1..=64).contains(&max_in_flight) {
                return Err(ApiError(
                    StatusCode::BAD_REQUEST,
                    "max_in_flight must be between 1 and 64.".into(),
                ));
            }
            (None, Some(max_in_flight))
        }
    };
    // Settings exist before they change.
    state
        .service
        .ledger
        .settings(&pipeline.uuid, pipeline.max_concurrent_runs)?;
    let (_, applied) = state.service.ledger.update_settings(
        &pipeline.uuid,
        request.expected_config_revision,
        paused,
        max,
    )?;
    if !applied {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "The pipeline's settings changed since they were read; review them again.".into(),
        ));
    }
    if let Some(paused) = paused
        && let Some(switch) = state
            .service
            .stream_pause
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&pipeline.uuid)
    {
        switch.send_replace(paused);
    }
    state.service.wake();
    Ok(Json(ControlReceipt {
        request_id: request.request_id,
        pipeline: state.service.pipeline_snapshot(pipeline)?,
    }))
}
