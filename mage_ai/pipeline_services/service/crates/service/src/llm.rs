//! `mage-service llm`: the LLM gateway for blocks (`LLM_GATEWAY.md`, crate mage-llm) over
//! HTTP. `POST /v1/chat/completions` takes OpenAI's chat request (any OpenAI client works,
//! with `base_url` the gateway's), counted for the run, pipeline and block of the
//! `x-mage-run`, `x-mage-pipeline` and `x-mage-block` headers; `GET /v1/llm/usage?run=`
//! (or `pipeline=`) says what was spent; `GET /metrics` serves Prometheus counters. With
//! `MAGE_LLM_TOKEN` set, requests other than /healthz and /metrics carry it as a bearer token.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::{Value, json};

use crate::log;

/// The largest chat request the gateway takes.
const MAX_REQUEST_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone)]
struct LlmState {
    gateway: Arc<mage_llm::Gateway>,
    token: Option<String>,
}

fn failure(status: u16, message: &str) -> Response {
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
        Json(json!({"error": {"message": message, "type": "mage_llm_gateway"}})),
    )
        .into_response()
}

fn allowed(state: &LlmState, headers: &HeaderMap) -> bool {
    let Some(token) = &state.token else {
        return true;
    };
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|given| given == token)
}

fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.is_empty())
        .map(String::from)
}

async fn chat(State(state): State<LlmState>, headers: HeaderMap, body: Json<Value>) -> Response {
    if !allowed(&state, &headers) {
        return failure(
            401,
            "The request does not carry the gateway's token (MAGE_LLM_TOKEN).",
        );
    }
    let context = mage_llm::Context {
        run: header(&headers, "x-mage-run"),
        pipeline: header(&headers, "x-mage-pipeline"),
        block: header(&headers, "x-mage-block"),
    };
    let gateway = state.gateway.clone();
    // Providers answer in seconds: off the runtime's threads.
    match tokio::task::spawn_blocking(move || gateway.chat(body.0, &context)).await {
        Ok(Ok((answer, answered))) => {
            let mut response = Json(answer).into_response();
            let headers = response.headers_mut();
            for (name, value) in [
                ("x-mage-llm-route", answered.route),
                ("x-mage-llm-cost-usd", format!("{:.6}", answered.cost_usd)),
                ("x-mage-llm-cached", answered.cached.to_string()),
            ] {
                if let Ok(value) = value.parse() {
                    headers.insert(name, value);
                }
            }
            response
        }
        Ok(Err(error)) => failure(error.status, &error.message),
        Err(error) => failure(
            500,
            &format!("The gateway stopped on this request: {error}"),
        ),
    }
}

async fn usage(
    State(state): State<LlmState>,
    headers: HeaderMap,
    Query(query): Query<std::collections::HashMap<String, String>>,
) -> Response {
    if !allowed(&state, &headers) {
        return failure(
            401,
            "The request does not carry the gateway's token (MAGE_LLM_TOKEN).",
        );
    }
    let gateway = state.gateway.clone();
    let found = tokio::task::spawn_blocking(move || {
        gateway.store().usage(
            query.get("run").map(String::as_str),
            query.get("pipeline").map(String::as_str),
        )
    })
    .await;
    match found {
        Ok(Ok(usage)) => Json(usage).into_response(),
        Ok(Err(error)) => failure(500, &error),
        Err(error) => failure(500, &error.to_string()),
    }
}

fn router(state: LlmState) -> Router {
    Router::new()
        .route("/healthz", get(|| async { Json(json!({"status": "ok"})) }))
        // Long contexts and images in base64 pass axum's 2 MB default.
        .route(
            "/v1/chat/completions",
            post(chat).layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES)),
        )
        .route("/v1/llm/usage", get(usage))
        // Counts only, as the service's /metrics: open to the scraper without the token.
        .route(
            "/metrics",
            get(|State(state): State<LlmState>| async move {
                (
                    [(
                        axum::http::header::CONTENT_TYPE,
                        "text/plain; version=0.0.4",
                    )],
                    state.gateway.metrics(),
                )
            }),
        )
        .with_state(state)
}

/// The gateway bound on `listen`: its address, and the future that serves it.
async fn bind(
    config: &Path,
    data: &Path,
    listen: SocketAddr,
    token: Option<String>,
) -> Result<
    (
        SocketAddr,
        impl std::future::Future<Output = Result<(), String>> + use<>,
    ),
    String,
> {
    let text = std::fs::read_to_string(config)
        .map_err(|e| format!("Reading the LLM settings {}: {e}", config.display()))?;
    let value: Value = serde_json::from_str(&text)
        .map_err(|e| format!("The LLM settings {} are not JSON: {e}", config.display()))?;
    let settings = mage_llm::Settings::parse(&value)
        .map_err(|e| format!("The LLM settings {}: {e}", config.display()))?;
    let gateway = mage_llm::Gateway::open(settings, data)?;
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(|e| format!("Listening on {listen}: {e}"))?;
    let address = listener.local_addr().map_err(|e| e.to_string())?;
    log::info(&format!("LLM gateway listening on http://{address}"));
    let state = LlmState {
        gateway: Arc::new(gateway),
        token,
    };
    Ok((address, async move {
        crate::http_serve::serve(
            listener,
            router(state),
            crate::http_serve::header_timeout(),
            std::future::pending(),
        )
        .await
        .map_err(|e| format!("The LLM gateway stopped: {e}"))
    }))
}

/// Serves the gateway until the process is stopped; prints the address it listens on.
pub async fn serve(config: &Path, data: &Path, listen: SocketAddr) -> Result<(), String> {
    let token = std::env::var("MAGE_LLM_TOKEN")
        .ok()
        .filter(|t| !t.is_empty());
    let (_, serving) = bind(config, data, listen, token).await?;
    serving.await
}

/// The settings file an export writes when the project has llm.yaml.
pub const BUNDLED_SETTINGS: &str = "llm.json";

/// An exported service's gateway: with `<dir>/llm.json`, served in this process on a
/// loopback port with a token of its own, its usage and cache in `<data>/llm`. Returns the
/// variables block processes get (`MAGE_LLM_URL`, `MAGE_LLM_TOKEN`); none without the file.
pub async fn start_bundled(dir: &Path, data: &Path) -> Result<Vec<(String, String)>, String> {
    let config = dir.join(BUNDLED_SETTINGS);
    if !config.is_file() {
        return Ok(Vec::new());
    }
    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let listen = SocketAddr::from(([127, 0, 0, 1], 0));
    let (address, serving) = bind(&config, &data.join("llm"), listen, Some(token.clone())).await?;
    tokio::spawn(async move {
        if let Err(error) = serving.await {
            log::error(&error);
        }
    });
    Ok(vec![
        ("MAGE_LLM_URL".to_string(), format!("http://{address}")),
        ("MAGE_LLM_TOKEN".to_string(), token),
    ])
}
