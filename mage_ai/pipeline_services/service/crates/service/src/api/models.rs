//! Models a service serves, and its audit records.

use super::{
    Access, ApiError, ApiResult, AppState, Deserialize, HeaderMap, Json, Path, Query, State,
    StatusCode, Value, authorize, json,
};

#[derive(Deserialize)]
pub(crate) struct ModelsQuery {
    /// Days of shadow records the challengers' comparison covers.
    days: Option<u32>,
}

pub(crate) async fn models(
    State(state): State<AppState>,
    Query(query): Query<ModelsQuery>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    let days = query.days.unwrap_or(7).clamp(1, 366);
    let shadow_dir = state.service.data_dir.join("shadow");
    let models_list = state.service.manifest.models.clone();
    // The comparison reads files: off the async threads.
    let mut comparisons =
        tokio::task::spawn_blocking(move || crate::shadow::all(&shadow_dir, &models_list, days))
            .await
            .unwrap_or_default();
    let mut models = Vec::new();
    for model in &state.service.manifest.models {
        let metadata_path = state
            .service
            .service_dir
            .join(&model.path)
            .join("mage-model.json");
        let metadata = tokio::fs::read_to_string(&metadata_path)
            .await
            .ok()
            .and_then(|text| serde_json::from_str::<Value>(&text).ok())
            .unwrap_or(Value::Null);
        models.push(json!({
            "name": model.name,
            "uri": model.uri,
            "version": model.version,
            "run_id": model.run_id,
            "flavors": model.flavors,
            "sha256": model.sha256,
            "size_bytes": model.size_bytes,
            "metadata": metadata,
            "shadow_sample": model.shadow_sample,
            "challengers": comparisons.remove(&model.name).unwrap_or_default(),
        }));
    }
    Ok(Json(json!({"models": models})))
}

#[derive(Deserialize)]
pub(crate) struct AuditQuery {
    key: String,
    days: Option<u32>,
    limit: Option<usize>,
}

/// The audit records of one input key, newest first.
pub(crate) async fn audit_records(
    State(state): State<AppState>,
    Path(model): Path<String>,
    Query(query): Query<AuditQuery>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    known_model(&state, &model)?;
    let dir = state.service.data_dir.join("audit");
    let (days, limit) = (
        query.days.unwrap_or(30).clamp(1, 3660),
        query.limit.unwrap_or(100).clamp(1, 10_000),
    );
    let records = tokio::task::spawn_blocking(move || {
        crate::audit::find(&dir, &model, &query.key, days, limit)
    })
    .await
    .unwrap_or_default();
    Ok(Json(json!({ "records": records })))
}

/// Whether every audit file of the model is an unbroken chain.
pub(crate) async fn audit_verify(
    State(state): State<AppState>,
    Path(model): Path<String>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    known_model(&state, &model)?;
    let dir = state.service.data_dir.join("audit");
    let chains = tokio::task::spawn_blocking(move || crate::audit::verify(&dir, &model))
        .await
        .unwrap_or_default();
    let intact = chains.iter().all(|c| c.broken_at.is_none());
    Ok(Json(json!({ "intact": intact, "files": chains })))
}

pub(crate) fn known_model(state: &AppState, model: &str) -> ApiResult<()> {
    if state
        .service
        .manifest
        .models
        .iter()
        .any(|m| m.name == model)
    {
        Ok(())
    } else {
        Err(ApiError(StatusCode::NOT_FOUND, format!("no model {model}")))
    }
}

/// The models' rollouts (rollout.rs): settings, state, and the current step's statistics.
pub(crate) async fn rollouts(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Read)?;
    let (data, models, ledger) = (
        state.service.data_dir.clone(),
        state.service.manifest.models.clone(),
        state.service.ledger.clone(),
    );
    let list = tokio::task::spawn_blocking(move || {
        models
            .iter()
            .filter_map(|model| {
                let settings = model.rollout.as_ref()?;
                let current = crate::rollout::read_state(&data, &model.name);
                let step = current.as_ref().map(|s| {
                    // Shared rollouts: every replica's rows; this one's if the ledger fails.
                    ledger
                        .is_shared()
                        .then(|| {
                            crate::rollout::shared_step_stats(&ledger, &data, &model.name, s).ok()
                        })
                        .flatten()
                        .unwrap_or_else(|| {
                            crate::rollout::step_stats(
                                &data.join("shadow"),
                                &model.name,
                                &s.challenger,
                                s.step_started_at,
                            )
                        })
                });
                Some(json!({
                    "model": model.name,
                    "settings": settings,
                    "state": current,
                    "step": step,
                }))
            })
            .collect::<Vec<_>>()
    })
    .await
    .unwrap_or_default();
    Ok(Json(json!({ "rollouts": list })))
}

/// Pause, resume, promote or roll back a model's rollout. The `X-Mage-Actor` header names
/// who did it in the rollout's history.
pub(crate) async fn rollout_action(
    State(state): State<AppState>,
    Path((model, action)): Path<(String, String)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    authorize(&state, &headers, Access::Write)?;
    let who = headers
        .get("x-mage-actor")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.chars().take(80).collect::<String>())
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "the API".to_string());
    let (data, models, ledger) = (
        state.service.data_dir.clone(),
        state.service.manifest.models.clone(),
        state.service.ledger.clone(),
    );
    let known = models
        .iter()
        .any(|m| m.name == model && m.rollout.is_some());
    let result = tokio::task::spawn_blocking(move || {
        if ledger.is_shared() {
            crate::rollout::act_on_shared(&ledger, &data, &models, &model, &action, &who)
        } else {
            crate::rollout::act_on(&data, &models, &model, &action, &who)
        }
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    match result {
        Ok(after) => Ok(Json(json!({ "state": after }))),
        Err(error) if !known => Err(ApiError(StatusCode::NOT_FOUND, error)),
        Err(error) => Err(ApiError(StatusCode::CONFLICT, error)),
    }
}
