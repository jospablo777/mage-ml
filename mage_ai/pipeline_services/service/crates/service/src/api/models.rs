//! Models a service serves, and its audit records.

use super::*;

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
